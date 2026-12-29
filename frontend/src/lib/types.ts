import type { TIME_ZONE } from "./format";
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
  leaders_growth?: Row[];
  leaders_decline?: Row[];
  region_growth?: Row[];
  previous?: Row[];
  comparison_coverage?: Row[];
  previous_chart?: Row[];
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
export interface RealtimeDashboard {
  producer?: CdcProducerStatus | null;
  status: "fresh" | "stale" | "unavailable";
  message: string | null;
  data: {
    transaction_count: number;
    amount_total: string;
    success_count: number;
    failed_count: number;
  } | null;
  generated_at: string;
  latest_event_at: string | null;
  source_watermark_at: string | null;
  projection_updated_at: string | null;
  cutover_at: string | null;
  lag_seconds: number | null;
  freshness_threshold_seconds: number | null;
  window_minutes: number;
  window_start?: string | null;
  window_end?: string | null;
  timezone: typeof TIME_ZONE;
  scope: string;
  series?: RealtimePoint[] | null;
  series_status?: "available" | "unavailable";
  series_message?: string | null;
}
export interface RealtimePoint {
  bucket_start: string;
  bucket_end: string;
  transaction_count: number;
  amount_total: string;
  success_count: number;
  failed_count: number;
}
export interface Screen {
  title: string;
  subtitle: string;
  table: string;
  chart: string;
  note: string;
  sort: Record<string, string>;
}
export interface CdcAnalyticsResponse {
  producer?: CdcProducerStatus | null;
  status: "fresh" | "stale" | "unavailable";
  message: string | null;
  summary: Row | null;
  chart: Row[];
  merchants: Row[];
  stores: Row[];
  metadata: {
    merchant_id: string;
    store_id: string;
    merchant_name?: string | null;
    store_name?: string | null;
    catalog_source?: string | null;
  }[];
  catalog?: CdcCatalog | null;
  catalog_status?: "available" | "unavailable" | "partial";
  filters: Record<string, string>;
  window_minutes: number;
  window_start: string | null;
  window_end: string | null;
  latest_event_at: string | null;
  projection_updated_at: string | null;
  lag_seconds: number | null;
  scope: string;
}

export interface CdcCatalog {
  catalog_id: string;
  captured_at: string;
  merchants: {
    merchant_id: string;
    merchant_name: string;
    source_kind: "baseline_copy" | "isolated_demo";
  }[];
  stores: {
    store_id: string;
    merchant_id: string;
    store_name: string;
    source_kind: "baseline_copy" | "isolated_demo";
  }[];
}

export interface CdcProducerStatus {
  status:
    "running" | "paused" | "stopped" | "faulted" | "rate_limited" | "unknown";
  message: string;
  batch_size?: number;
  interval_seconds?: number;
  hourly_limit?: number | null;
  continuous?: boolean;
}
