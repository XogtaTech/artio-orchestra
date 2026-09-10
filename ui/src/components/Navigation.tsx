import { useEffect, useRef, useState } from "react";

export type Page = "overview" | "runs" | "jobs" | "lineage" | "airflow" | "environments" | "calendars" | "resources" | "events" | "notifications" | "audit";
export const navigation: Array<{ id: Page; label: string; glyph: string; group: string }> = [
  { id: "overview", label: "Overview", glyph: "⌁", group: "Workspace" },
  { id: "jobs", label: "Jobs", glyph: "◇", group: "Workspace" },
  { id: "lineage", label: "Lineage", glyph: "⋔", group: "Workspace" },
  { id: "runs", label: "Runs", glyph: "↻", group: "Operations" },
  { id: "events", label: "Events", glyph: "◌", group: "Operations" },
  { id: "notifications", label: "Notifications", glyph: "!", group: "Operations" },
  { id: "airflow", label: "Airflow", glyph: "⌘", group: "Platform" },
  { id: "environments", label: "Environments", glyph: "◎", group: "Platform" },
  { id: "calendars", label: "Calendars", glyph: "□", group: "Platform" },
  { id: "resources", label: "Resources", glyph: "▦", group: "Platform" },
  { id: "audit", label: "Audit", glyph: "≡", group: "Platform" },
];

export function useTheme() {
  const [preference] = useState(() => {
    try {
      return window.matchMedia?.("(prefers-color-scheme: dark)") ?? null;
    } catch { return null; }
  });
  const [theme, setTheme] = useState<"light" | "dark">(() => {
    try {
      return preference?.matches === true ? "dark" : "light";
    } catch { return "light"; }
  });
  useEffect(() => {
    if (!preference) return;
    let active = true;
    const update = (event: MediaQueryListEvent) => {
      if (active) setTheme(event.matches === true ? "dark" : "light");
    };
    let remove: (() => void) | undefined;
    // Use paired APIs so every installed listener can be removed on unmount.
    try {
      if (typeof preference.addEventListener === "function" && typeof preference.removeEventListener === "function") {
        preference.addEventListener("change", update);
        remove = () => preference.removeEventListener("change", update);
      }
    } catch { /* Older browsers may expose but not implement EventTarget. */ }
    if (!remove) {
      try {
        if (typeof preference.addListener === "function" && typeof preference.removeListener === "function") {
          preference.addListener(update);
          remove = () => preference.removeListener(update);
        }
      } catch { /* Keep the startup preference when neither listener API works. */ }
    }
    // Recheck after subscribing in case the OS changed between render and effect.
    try { setTheme(preference.matches === true ? "dark" : "light"); }
    catch { setTheme("light"); }
    return () => {
      active = false;
      try { remove?.(); } catch { /* A broken browser API must not break unmount. */ }
    };
  }, [preference]);
  useEffect(() => { document.documentElement.dataset.theme = theme; }, [theme]);
  return { theme };
}

export function NavigationPalette({ navigate, close }: { navigate: (page: Page) => void; close: () => void }) {
  const [query, setQuery] = useState("");
  const dialog = useRef<HTMLDivElement>(null);
  const input = useRef<HTMLInputElement>(null);
  const results = navigation.filter((item) => `${item.label} ${item.group}`.toLowerCase().includes(query.trim().toLowerCase()));
  useEffect(() => {
    const previous = document.activeElement as HTMLElement | null;
    const shell = document.querySelector(".app-shell");
    shell?.setAttribute("inert", "");
    input.current?.focus();
    return () => {
      shell?.removeAttribute("inert");
      if (previous?.isConnected) previous.focus();
    };
  }, []);
  return <div className="palette-backdrop" onClick={(event) => { if (event.target === event.currentTarget) close(); }}>
    <div ref={dialog} className="navigation-palette" role="dialog" aria-modal="true" aria-labelledby="palette-title" aria-describedby="palette-help" onKeyDown={(event) => {
      if (event.key === "Escape") { event.preventDefault(); event.stopPropagation(); close(); }
      const focusable = Array.from(dialog.current?.querySelectorAll<HTMLElement>("input, button") ?? []);
      const index = focusable.indexOf(document.activeElement as HTMLElement);
      if (event.key === "Tab") {
        if (event.shiftKey && index <= 0) { event.preventDefault(); focusable.at(-1)?.focus(); }
        else if (!event.shiftKey && index === focusable.length - 1) { event.preventDefault(); focusable[0]?.focus(); }
      }
      if (event.key === "ArrowDown" || event.key === "ArrowUp") {
        event.preventDefault();
        const destinations = Array.from(dialog.current?.querySelectorAll<HTMLButtonElement>(".palette-result") ?? []);
        const current = destinations.indexOf(document.activeElement as HTMLButtonElement);
        const next = event.key === "ArrowDown" ? (current + 1) % destinations.length : (current <= 0 ? destinations.length - 1 : current - 1);
        destinations[next]?.focus();
      }
      if (event.key === "Enter" && event.target === input.current && results[0]) {
        event.preventDefault(); navigate(results[0].id); close();
      }
    }}>
      <header><h2 id="palette-title">Go to page</h2><button className="secondary-button" onClick={close} aria-label="Close navigation">Esc</button></header>
      <input ref={input} aria-label="Search navigation" placeholder="Search pages or groups…" value={query} onChange={(event) => setQuery(event.target.value)} />
      <p id="palette-help">↑ ↓ to browse · Enter to open · Escape to close</p>
      <div className="palette-results">
        {results.map((item) => <button className="palette-result" key={item.id} onClick={() => { navigate(item.id); close(); }}><span>{item.label}</span><small>{item.group}</small></button>)}
        {!results.length && <p role="status">No matching pages. Try “runs” or “platform”.</p>}
      </div>
    </div>
  </div>;
}