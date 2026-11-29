import { STATUS_OPTIONS, toggleStatus } from "./home-list-filter-menu";
import type { MenuAction } from "@react-native-menu/menu";
import { NativeStackScreenOptions } from "../../native/StackHeader";
import { ThreadListToolbar } from "./ThreadListToolbar";
import type { HomeHeaderProps } from "./HomeHeader.types";

export type { HomeHeaderEnvironment } from "./HomeHeader.types";

function checkedMenuState(checked: boolean) {
  return checked ? ("on" as const) : undefined;
}

export function HomeHeader(props: HomeHeaderProps) {
  const hasCustomListOptions =
    props.selectedEnvironmentId !== null ||
    props.selectedProjectKey !== null ||
    props.statusFilters !== null ||
    props.statusSort !== "default";
  const menuActions: MenuAction[] = [
    {
      id: "status",
      title: "Status",
      subactions: [
        {
          id: "status:all",
          title: "All statuses",
          state: checkedMenuState(props.statusFilters === null),
        },
        ...STATUS_OPTIONS.map(({ id, title }) => ({
          id: `status:${id}`,
          title,
          state: checkedMenuState(props.statusFilters?.includes(id) === true),
        })),
      ],
    },
    {
      id: "sort",
      title: "Thread order",
      subactions: [
        {
          id: "sort:default",
          title: "Default",
          state: checkedMenuState(props.statusSort === "default"),
        },
        {
          id: "sort:attention-first",
          title: "Attention first",
          state: checkedMenuState(props.statusSort === "attention-first"),
        },
      ],
    },
    {
      id: "environment",
      title: "Environment",
      subactions: [
        {
          id: "environment:all",
          title: "All environments",
          state: checkedMenuState(props.selectedEnvironmentId === null),
        },
        ...props.environments.map((environment) => ({
          id: `environment:${environment.environmentId}`,
          title: environment.label,
          state: checkedMenuState(props.selectedEnvironmentId === environment.environmentId),
        })),
      ],
    },
    ...(props.projects.length === 0
      ? []
      : ([
          {
            id: "project",
            title: "Project",
            subactions: [
              {
                id: "project:all",
                title: "All projects",
                state: checkedMenuState(props.selectedProjectKey === null),
              },
              ...props.projects.map((project) => ({
                id: `project:${project.key}`,
                title: project.label,
                state: checkedMenuState(props.selectedProjectKey === project.key),
              })),
            ],
          },
        ] satisfies MenuAction[])),
  ];
  const handleMenuAction = (event: { nativeEvent: { event: string } }) => {
    const id = event.nativeEvent.event;
    if (id === "status:all") {
      props.onStatusFiltersChange(null);
      return;
    }
    if (id.startsWith("status:")) {
      const option = STATUS_OPTIONS.find((item) => `status:${item.id}` === id);
      if (option) props.onStatusFiltersChange(toggleStatus(props.statusFilters, option.id));
      return;
    }
    if (id === "sort:default" || id === "sort:attention-first") {
      props.onStatusSortChange(id.slice(5) as "default" | "attention-first");
      return;
    }
    if (id === "environment:all") {
      props.onEnvironmentChange(null);
      return;
    }

    if (id.startsWith("environment:")) {
      const environmentId = id.slice("environment:".length);
      const environment = props.environments.find(
        (candidate) => candidate.environmentId === environmentId,
      );
      if (environment) {
        props.onEnvironmentChange(environment.environmentId);
      }
      return;
    }

    if (id === "project:all") {
      props.onProjectChange(null);
      return;
    }

    if (id.startsWith("project:")) {
      const projectKey = id.slice("project:".length);
      if (props.projects.some((project) => project.key === projectKey)) {
        props.onProjectChange(projectKey);
      }
      return;
    }
  };

  return (
    <>
      <NativeStackScreenOptions options={{ headerShown: false }} />
      <ThreadListToolbar
        searchQuery={props.searchQuery}
        onSearchQueryChange={props.onSearchQueryChange}
        filterActions={menuActions}
        filterCustomized={hasCustomListOptions}
        onFilterAction={handleMenuAction}
        onOpenEnvironments={props.onOpenEnvironments}
      />
    </>
  );
}
