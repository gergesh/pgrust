// The live queries the demo subscribes to. The server guarantees that the set
// of root-table rows it delivers equals the query result; ordering and limit
// are re-applied client side (see deriveView in store.ts), so each query
// carries its root table, order and limit alongside the SQL text. Orders end
// with the primary key so they are total and match a direct SQL run exactly.

export interface LiveQuery {
  key: string;
  title: string;
  sql: string;
  table: string;
  orderBy: [column: string, dir: "asc" | "desc"][];
  limit?: number;
}

export const QUERIES = {
  topOpen: {
    key: "topOpen",
    title: "Top open issues by votes",
    sql: "SELECT * FROM issue WHERE status = 'open' ORDER BY votes DESC, id ASC LIMIT 5",
    table: "issue",
    orderBy: [["votes", "desc"], ["id", "asc"]],
    limit: 5,
  },
  withComments: {
    key: "withComments",
    title: "Issues with comments",
    sql: "SELECT * FROM issue WHERE EXISTS (SELECT 1 FROM comment WHERE comment.issue_id = issue.id) ORDER BY id",
    table: "issue",
    orderBy: [["id", "asc"]],
  },
  allIssues: {
    key: "allIssues",
    title: "All issues",
    sql: "SELECT * FROM issue ORDER BY id",
    table: "issue",
    orderBy: [["id", "asc"]],
  },
  comments: {
    key: "comments",
    title: "Comments",
    sql: "SELECT * FROM comment ORDER BY id",
    table: "comment",
    orderBy: [["id", "asc"]],
  },
} satisfies Record<string, LiveQuery>;

export const ALL_QUERIES: LiveQuery[] = Object.values(QUERIES);
