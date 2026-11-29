import { STATUS_OPTIONS, toggleStatus } from "./home-list-filter-menu";
import { Pressable, ScrollView } from "react-native";
import { SymbolView } from "../../components/ui/AppSymbol";
import { ListFilterMenu } from "../workspace/ListFilterMenu";
import type { HomeHeaderProps } from "./HomeHeader.types";

export function ThreadListFilters(
  props: Pick<
    HomeHeaderProps,
    | "environments"
    | "projects"
    | "selectedEnvironmentId"
    | "selectedProjectKey"
    | "statusFilters"
    | "statusSort"
    | "onStatusFiltersChange"
    | "onStatusSortChange"
    | "onEnvironmentChange"
    | "onProjectChange"
  > & {
    /** List padding the scroller bleeds through so pills start where row content does. */
    readonly gutter: number;
  },
) {
  const selectedEnvironment = props.environments.find(
    (environment) => environment.environmentId === props.selectedEnvironmentId,
  );
  const selectedProject = props.projects.find(
    (project) => project.key === props.selectedProjectKey,
  );
  return (
    <ScrollView
      horizontal
      showsHorizontalScrollIndicator={false}
      style={{ marginHorizontal: -props.gutter }}
      contentContainerStyle={{ paddingHorizontal: 20, paddingTop: 2, paddingBottom: 10, gap: 8 }}
    >
      <ListFilterMenu
        label={selectedEnvironment?.label ?? "All environments"}
        accessibilityLabel="Filter threads by environment"
        active={selectedEnvironment !== undefined}
        actions={[
          {
            id: "all",
            title: "All environments",
            state: props.selectedEnvironmentId === null ? "on" : "off",
          },
          ...props.environments.map((environment) => ({
            id: JSON.stringify(environment.environmentId),
            title: environment.label,
            state:
              environment.environmentId === props.selectedEnvironmentId
                ? ("on" as const)
                : ("off" as const),
          })),
        ]}
        onSelect={(id) => {
          if (id === "all") props.onEnvironmentChange(null);
          else {
            const environment = props.environments.find(
              (candidate) => JSON.stringify(candidate.environmentId) === id,
            );
            if (environment) props.onEnvironmentChange(environment.environmentId);
          }
        }}
      />
      <ListFilterMenu
        label={selectedProject?.label ?? "All projects"}
        accessibilityLabel="Filter threads by project"
        active={selectedProject !== undefined}
        actions={[
          {
            id: "all",
            title: "All projects",
            state: props.selectedProjectKey === null ? "on" : "off",
          },
          ...props.projects.map((project) => ({
            id: JSON.stringify(project.key),
            title: project.label,
            state: project.key === props.selectedProjectKey ? ("on" as const) : ("off" as const),
          })),
        ]}
        onSelect={(id) => {
          if (id === "all") props.onProjectChange(null);
          else {
            const project = props.projects.find(
              (candidate) => JSON.stringify(candidate.key) === id,
            );
            if (project) props.onProjectChange(project.key);
          }
        }}
      />
      <ListFilterMenu
        label={
          props.statusFilters === null ? "All statuses" : `Status (${props.statusFilters.length})`
        }
        accessibilityLabel="Filter threads by status"
        active={props.statusFilters !== null}
        actions={[
          { id: "all", title: "All statuses", state: props.statusFilters === null ? "on" : "off" },
          ...STATUS_OPTIONS.map(({ id, title }) => ({
            id,
            title,
            state: props.statusFilters?.includes(id) ? ("on" as const) : ("off" as const),
          })),
        ]}
        onSelect={(id) => {
          if (id === "all") props.onStatusFiltersChange(null);
          else {
            const option = STATUS_OPTIONS.find((item) => item.id === id);
            if (option) props.onStatusFiltersChange(toggleStatus(props.statusFilters, option.id));
          }
        }}
      />
      <ListFilterMenu
        label={props.statusSort === "default" ? "Default order" : "Attention first"}
        accessibilityLabel="Sort threads"
        active={props.statusSort !== "default"}
        actions={[
          { id: "default", title: "Default", state: props.statusSort === "default" ? "on" : "off" },
          {
            id: "attention-first",
            title: "Attention first",
            state: props.statusSort === "attention-first" ? "on" : "off",
          },
        ]}
        onSelect={(id) => {
          if (id === "default" || id === "attention-first") props.onStatusSortChange(id);
        }}
      />
      {props.selectedEnvironmentId !== null ||
      props.selectedProjectKey !== null ||
      props.statusFilters !== null ? (
        <Pressable
          accessibilityRole="button"
          accessibilityLabel="Reset thread filters"
          className="h-8 w-8 items-center justify-center"
          onPress={() => {
            props.onEnvironmentChange(null);
            props.onProjectChange(null);
            props.onStatusFiltersChange(null);
          }}
        >
          <SymbolView name="xmark.circle.fill" size={18} tintColorClassName="accent-icon-muted" />
        </Pressable>
      ) : null}
    </ScrollView>
  );
}
