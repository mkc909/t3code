import {
  THREAD_TRIAGE_FILTER_OPTIONS,
  normalizeThreadTriageFilters,
  normalizeThreadTriageSort,
} from "@t3tools/client-runtime/state/thread-triage";
import type { EnvironmentId } from "@t3tools/contracts";

export type StatusFilters = ReturnType<typeof normalizeThreadTriageFilters>;
export type StatusSort = ReturnType<typeof normalizeThreadTriageSort>;
export const STATUS_OPTIONS = THREAD_TRIAGE_FILTER_OPTIONS.map(({ value, label }) => ({
  id: value,
  title: label,
}));
export function toggleStatus(
  filters: StatusFilters,
  id: (typeof STATUS_OPTIONS)[number]["id"],
): StatusFilters {
  const selected = filters ?? [];
  return selected.includes(id) ? selected.filter((value) => value !== id) : [...selected, id];
}

export interface HomeListFilterMenuEnvironment {
  readonly environmentId: EnvironmentId;
  readonly label: string;
}

export interface HomeListFilterMenuProject {
  readonly key: string;
  readonly label: string;
}

type HomeListFilterMenuAction = {
  readonly type: "action";
  readonly title: string;
  readonly subtitle?: string;
  readonly state?: "on" | "off";
  readonly onPress: () => void;
};

type HomeListFilterMenuSubmenu = {
  readonly type: "submenu";
  readonly title: string;
  readonly items: HomeListFilterMenuAction[];
};

export interface HomeListFilterMenu {
  readonly title: string;
  readonly items: Array<HomeListFilterMenuAction | HomeListFilterMenuSubmenu>;
}

export function buildHomeListFilterMenu(props: {
  readonly environments: ReadonlyArray<HomeListFilterMenuEnvironment>;
  readonly projects: ReadonlyArray<HomeListFilterMenuProject>;
  readonly selectedEnvironmentId: EnvironmentId | null;
  readonly selectedProjectKey: string | null;
  readonly onEnvironmentChange: (environmentId: EnvironmentId | null) => void;
  readonly onProjectChange: (projectKey: string | null) => void;
  readonly statusFilters: StatusFilters;
  readonly statusSort: StatusSort;
  readonly onStatusFiltersChange: (value: StatusFilters) => void;
  readonly onStatusSortChange: (value: StatusSort) => void;
}): HomeListFilterMenu {
  const items: Array<HomeListFilterMenuAction | HomeListFilterMenuSubmenu> = [];

  items.push({
    type: "submenu",
    title: "Environment",
    items: [
      {
        type: "action",
        title: "All environments",
        subtitle: "Show threads from every environment",
        state: props.selectedEnvironmentId === null ? "on" : "off",
        onPress: () => props.onEnvironmentChange(null),
      },
      ...props.environments.map((environment) => ({
        type: "action" as const,
        title: environment.label,
        state:
          props.selectedEnvironmentId === environment.environmentId
            ? ("on" as const)
            : ("off" as const),
        onPress: () => props.onEnvironmentChange(environment.environmentId),
      })),
    ],
  });

  if (props.projects.length > 0) {
    items.push({
      type: "submenu",
      title: "Project",
      items: [
        {
          type: "action",
          title: "All projects",
          subtitle: "Show threads from every project",
          state: props.selectedProjectKey === null ? "on" : "off",
          onPress: () => props.onProjectChange(null),
        },
        ...props.projects.map((project) => ({
          type: "action" as const,
          title: project.label,
          state: props.selectedProjectKey === project.key ? ("on" as const) : ("off" as const),
          onPress: () => props.onProjectChange(project.key),
        })),
      ],
    });
  }

  items.push({
    type: "submenu",
    title: "Status",
    items: [
      {
        type: "action",
        title: "All statuses",
        state: props.statusFilters === null ? "on" : "off",
        onPress: () => props.onStatusFiltersChange(null),
      },
      ...STATUS_OPTIONS.map(({ id, title }) => ({
        type: "action" as const,
        title,
        state: props.statusFilters?.includes(id) ? ("on" as const) : ("off" as const),
        onPress: () => props.onStatusFiltersChange(toggleStatus(props.statusFilters, id)),
      })),
    ],
  });
  items.push({
    type: "submenu",
    title: "Thread order",
    items: [
      {
        type: "action",
        title: "Default",
        state: props.statusSort === "default" ? "on" : "off",
        onPress: () => props.onStatusSortChange("default"),
      },
      {
        type: "action",
        title: "Attention first",
        state: props.statusSort === "attention-first" ? "on" : "off",
        onPress: () => props.onStatusSortChange("attention-first"),
      },
    ],
  });
  return {
    title: "Thread list options",
    items,
  };
}
