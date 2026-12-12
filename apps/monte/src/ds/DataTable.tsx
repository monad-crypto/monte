import type { ReactNode } from "react";
import { cx } from "./cx.ts";
import { Icon } from "./Icon.tsx";
import { useArrivals } from "./arrivals.tsx";
import "./DataTable.css";

export interface Column<Row> {
  key: string;
  header: ReactNode;
  title?: string;
  align?: "left" | "right";
  sortable?: boolean;
  /** This column's sort in this direction is the table's resting order: no
      arrow for it, since an arrow says "you changed the order". */
  restingDir?: 1 | -1;
  width?: number | string;
  render: (row: Row) => ReactNode;
}

export interface DataTableProps<Row> {
  columns: Column<Row>[];
  rows: readonly Row[];
  rowKey: (row: Row) => string;
  label: string;
  sort?: { key: string; dir: 1 | -1 };
  onSort?: (key: string) => void;
  selectedKey?: string | null;
  /** Several rows chosen at once (ticked for a comparison, say); with it, selectedKey is not used. */
  selectedKeys?: ReadonlySet<string>;
  onRowClick?: (row: Row) => void;
  dense?: boolean;
  empty?: ReactNode;
  className?: string;
  /** Fixed height in px: the table scrolls inside it instead of growing. */
  height?: number;
  /** Rows new since the last render are tinted briefly; a new scope starts over. */
  scope?: unknown;
}

export function DataTable<Row>({
  columns, rows, rowKey, label, sort, onSort, selectedKey, selectedKeys, onRowClick, dense, empty, className, height, scope,
}: DataTableProps<Row>) {
  const keys = rows.map(rowKey);
  const fresh = useArrivals(keys, scope);
  return (
    <div className={cx("ds-table-scroll", height != null && "ds-table-scroll--fixed", className)} style={height != null ? { height } : undefined}>
      <table className={cx("ds-table", dense && "ds-table--dense", onRowClick && "ds-table--interactive")} aria-label={label}>
        <thead>
          <tr>
            {columns.map(column => {
              const active = sort?.key === column.key;
              const resting = active && column.restingDir != null && sort!.dir === column.restingDir;
              const right = column.align === "right";
              return (
                <th
                  key={column.key}
                  className={cx(right && "ds-table__right")}
                  data-col={column.key}
                  style={column.width != null ? { width: column.width } : undefined}
                  aria-sort={active ? (sort!.dir > 0 ? "ascending" : "descending") : undefined}
                  scope="col"
                >
                  {column.sortable && onSort ? (
                    <button type="button" className={cx("ds-table__sort", active && "ds-table__sort--active")} data-tip={column.title} onClick={() => onSort(column.key)}>
                      {right ? <SortArrow active={active && !resting} dir={sort?.dir} /> : null}
                      {column.header}
                      {right ? null : <SortArrow active={active && !resting} dir={sort?.dir} />}
                    </button>
                  ) : (
                    <span data-tip={column.title}>{column.header}</span>
                  )}
                </th>
              );
            })}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, i) => {
            const key = keys[i];
            return (
              <tr
                key={key}
                data-key={key}
                className={fresh.has(key) ? "is-new" : undefined}
                aria-selected={selectedKeys ? selectedKeys.has(key) : selectedKey != null ? selectedKey === key : undefined}
                onClick={onRowClick ? () => onRowClick(row) : undefined}
              >
                {columns.map(column => (
                  <td key={column.key} data-col={column.key} className={cx(column.align === "right" && "ds-table__right")}>
                    {column.render(row)}
                  </td>
                ))}
              </tr>
            );
          })}
        </tbody>
      </table>
      {rows.length === 0 ? empty : null}
    </div>
  );
}

function SortArrow({ active, dir }: { active: boolean; dir?: number }) {
  return <span className="ds-table__arrow">{active ? <Icon name={dir && dir > 0 ? "arrowUp" : "arrowDown"} size={11} /> : null}</span>;
}
