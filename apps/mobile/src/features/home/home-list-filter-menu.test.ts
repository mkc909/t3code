import { expect, it, vi } from "vite-plus/test";
import { buildHomeListFilterMenu, toggleStatus } from "./home-list-filter-menu";

it("offers independent status choices and an explicit All reset", () => {
  const onStatusFiltersChange = vi.fn();
  const menu = buildHomeListFilterMenu({
    environments: [],
    projects: [],
    selectedEnvironmentId: null,
    selectedProjectKey: null,
    statusFilters: ["unread"],
    statusSort: "default",
    onEnvironmentChange: vi.fn(),
    onProjectChange: vi.fn(),
    onStatusFiltersChange,
    onStatusSortChange: vi.fn(),
  });
  const status = menu.items.find((item) => item.title === "Status");
  if (!status || status.type !== "submenu") throw new Error("Missing status menu");
  status.items.find((item) => item.title === "Working")!.onPress();
  expect(onStatusFiltersChange).toHaveBeenLastCalledWith(["unread", "working"]);
  status.items.find((item) => item.title === "All statuses")!.onPress();
  expect(onStatusFiltersChange).toHaveBeenLastCalledWith(null);
  expect(toggleStatus(["unread"], "unread")).toEqual([]);
});
