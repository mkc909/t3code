import * as Schema from "effect/Schema";
import { ListFilterIcon } from "lucide-react";
import {
  THREAD_TRIAGE_FILTER_OPTIONS,
  normalizeThreadTriageFilters,
  normalizeThreadTriageSort,
} from "@t3tools/client-runtime/state/thread-triage";
import { useLocalStorage } from "../../hooks/useLocalStorage";

export function useSidebarTriagePreferences() {
  const [stored, save] = useLocalStorage<unknown, unknown>(
    "t3code:sidebar-triage:v1",
    null,
    Schema.Unknown,
  );
  const value = stored !== null && typeof stored === "object" ? stored : {};
  const filters = normalizeThreadTriageFilters("filters" in value ? value.filters : null);
  const sort = normalizeThreadTriageSort("sort" in value ? value.sort : null);
  return {
    filters,
    sort,
    setFilters: (next: typeof filters) => save({ filters: next, sort }),
    setSort: (next: typeof sort) => save({ filters, sort: next }),
    reset: () => save(null),
  };
}

export function SidebarTriageControls(props: ReturnType<typeof useSidebarTriagePreferences>) {
  const active = props.filters !== null || props.sort !== "default";
  return (
    <details className="relative shrink-0">
      <summary
        aria-label={
          active
            ? "Thread status and sorting options, customized"
            : "Thread status and sorting options"
        }
        className="flex size-7 cursor-pointer list-none items-center justify-center rounded-md hover:bg-accent focus-visible:outline focus-visible:outline-2"
      >
        <ListFilterIcon className={active ? "size-4 text-primary" : "size-4"} />
        {active ? <span className="sr-only">Filters active</span> : null}
      </summary>
      <div className="absolute left-0 top-full z-50 mt-1 w-56 rounded-md border bg-popover p-3 text-popover-foreground shadow-md">
        <fieldset className="space-y-2">
          <legend className="mb-2 text-sm font-medium">Thread status</legend>
          <label className="flex items-center gap-2 text-sm">
            <input
              type="checkbox"
              checked={props.filters === null}
              onChange={() => props.setFilters(null)}
            />
            All statuses
          </label>
          {THREAD_TRIAGE_FILTER_OPTIONS.map((option) => (
            <label key={option.value} className="flex items-center gap-2 text-sm">
              <input
                type="checkbox"
                checked={props.filters?.includes(option.value) ?? false}
                onChange={() => {
                  const current = props.filters ?? [];
                  props.setFilters(
                    current.includes(option.value)
                      ? current.filter((value) => value !== option.value)
                      : [...current, option.value],
                  );
                }}
              />
              {option.label}
            </label>
          ))}
          {props.filters?.length === 0 ? (
            <p className="text-xs text-muted-foreground">
              No statuses selected. Choose a status or All.
            </p>
          ) : null}
        </fieldset>
        <label className="mt-3 block text-sm">
          Inbox order
          <select
            className="mt-1 w-full rounded border bg-popover p-1"
            value={props.sort}
            onChange={(event) => props.setSort(normalizeThreadTriageSort(event.target.value))}
          >
            <option value="default">Current order</option>
            <option value="attention-first">Needs attention first</option>
          </select>
        </label>
        <p className="mt-2 text-xs text-muted-foreground">
          Applies to loaded threads within the current project and search. Pinned and shelf
          placement stay unchanged.
        </p>
        {active ? (
          <button type="button" className="mt-2 text-sm underline" onClick={props.reset}>
            Reset status and order
          </button>
        ) : null}
      </div>
    </details>
  );
}
