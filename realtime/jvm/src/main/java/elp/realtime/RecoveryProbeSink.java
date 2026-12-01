package elp.realtime;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

/** One-shot test hook; each fault is proven by an exclusive marker in the dedicated test volume. */
final class RecoveryProbeSink extends RichSinkFunction<String> implements CheckpointedFunction, CheckpointListener {
    private final RichSinkFunction<String> sink;
    private final String point;
    private final String marker;
    private transient boolean wrote;
    private transient long checkpointWithWrites;

    RecoveryProbeSink(RichSinkFunction<String> sink, String point, String run) {
        if (!point.equals("before-write") && !point.equals("after-write") && !point.equals("after-checkpoint")) {
            throw new IllegalArgumentException("invalid recovery probe point");
        }
        if (!run.matches("[a-z0-9-]{4,64}")) throw new IllegalArgumentException("invalid recovery probe run ID");
        this.sink = sink;
        this.point = point;
        this.marker = "/opt/flink/rt-state/probes/" + run + "-" + point;
    }

    @Override public void setRuntimeContext(org.apache.flink.api.common.functions.RuntimeContext context) {
        super.setRuntimeContext(context);
        sink.setRuntimeContext(context);
    }

    @Override public void open(OpenContext context) throws Exception {
        checkpointWithWrites = -1;
        sink.open(context);
    }

    @Override public void invoke(String row, Context ctx) throws Exception {
        fault("before-write", "before external write");
        sink.invoke(row, ctx);
        wrote = true;
        fault("after-write", "external write returned; checkpoint barrier has not been processed by sink");
    }

    @Override public void snapshotState(FunctionSnapshotContext context) {
        if (wrote && checkpointWithWrites < 0) checkpointWithWrites = context.getCheckpointId();
    }

    @Override public void initializeState(FunctionInitializationContext context) { /* marker survives task restart */ }

    @Override public void notifyCheckpointComplete(long checkpointId) throws Exception {
        if (checkpointWithWrites >= 0 && checkpointId >= checkpointWithWrites) {
            fault("after-checkpoint", "external write included in completed checkpoint " + checkpointId);
        }
    }

    private void fault(String at, String details) throws Exception {
        if (!point.equals(at)) return;
        Path file = Path.of(marker);
        Files.createDirectories(file.getParent());
        try {
            Files.writeString(file, details + "\n", java.nio.file.StandardOpenOption.CREATE_NEW);
        } catch (FileAlreadyExistsException restored) {
            return;
        }
        throw new IllegalStateException("intentional recovery probe: " + at + ": " + details);
    }

    @Override public void close() throws Exception { sink.close(); }
}
