export type Tab = "overview" | "sales" | "merchant" | "region" | "pos";
export type Value = string | number | boolean | null;
export type Row = Record<string, Value>;
export type Filters = Record<string, string>;
export interface Freshness {
  table_name: string;
  gold_updated_at: string | null;
}
export interface Metadata {
  sort_columns?: Record<Tab, string[]>;
  periods: Row[];
  mcc: Row[];
  provinces: Row[];
  areas: Row[];
  statuses: Row[];
  freshness: Freshness[];
}
export interface Report {
  summary: Row[];
  rows: Row[];
  count: Row[];
  filters: Filters;
  page_size: number;
  comparison_complete: boolean;
  freshness: Freshness[];
  cache_seconds: number;
  query_contract: string;
  chart?: Row[];
  trend?: Row[];
  coverage?: Row[];
}
export interface Profile {
  profile: Row[];
  recommendations: Row[];
  coverage: Row[];
  freshness: Freshness[];
}
export interface Screen {
  title: string;
  subtitle: string;
  table: string;
  chart: string;
  note: string;
  sort: Record<string, string>;
}
