(() => {
  "use strict";

  const storageKey = "db-explorer.theme";
  const root = document.documentElement;

  function applyTheme(preference) {
    if (preference === "light" || preference === "dark") {
      root.dataset.theme = preference;
      return preference;
    }

    delete root.dataset.theme;
    return "system";
  }

  let savedPreference;
  try {
    savedPreference = window.localStorage.getItem(storageKey);
  } catch {
    // The system preference still works when browser storage is unavailable.
  }
  const preference = applyTheme(savedPreference);

  document.addEventListener("DOMContentLoaded", () => {
    const control = document.getElementById("theme-control");
    const select = document.getElementById("theme-preference");
    select.value = preference;

    select.addEventListener("change", () => {
      const selectedPreference = applyTheme(select.value);
      try {
        window.localStorage.setItem(storageKey, selectedPreference);
      } catch {
        // The selected theme remains active on this page without storage.
      }
    });

    control.hidden = false;
  }, { once: true });
})();
