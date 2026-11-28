def _load(data):
    import yaml

    class UniqueSafeLoader(yaml.SafeLoader):
        # 기본 YAML 파서는 중복 키를 마지막 값으로 덮어쓴다. 안전 옵션을 숨기지 않도록 거부한다.
        def construct_mapping(self, node, deep=False):
            self.flatten_mapping(node)
            mapping = {}
            for key, value in node.value:
                name = self.construct_object(key, deep=deep)
                if not isinstance(name, str) or name in mapping:
                    raise yaml.YAMLError('invalid or duplicate mapping key')
                mapping[name] = self.construct_object(value, deep=deep)
            return mapping

    return yaml.load(data, Loader=UniqueSafeLoader)
