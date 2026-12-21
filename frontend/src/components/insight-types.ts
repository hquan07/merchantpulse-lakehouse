import type { Row } from "@/lib/types";
import type { ModelEvaluation } from "./model-evaluation";
import type { Profile, Segment } from "./insight-details";

export type Insight = {
  incident_id?: string;
  run_id?: string;
  source?: string;
  threshold?: string;
  unit?: string;
  rule_version?: number;
  metric?: string;
  cluster_id?: number;
  merchant_id: string;
  data_date: string;
  reason?: string;
  severity?: string;
  actual?: string;
  baseline?: number;
  transaction_support?: number;
  label?: string;
  revenue_30d?: string;
  growth?: number;
  series?: Row[];
  segment?: Segment;
  eligible_status?: string;
  duration_days?: number;
  first_date?: string;
};
export type InsightResult = {
  view?: string;
  evaluation?: ModelEvaluation;
  status: string;
  run_id: string;
  model_version?: string;
  deep_learning?: { architecture: number[]; promoted: boolean; reason: string };
  data_date?: string;
  data_start?: string;
  rows?: Insight[];
  count?: number;
  counts?: { kind: string; n: number }[];
  merchants_to_review?: number;
  segmentation?: {
    groups: {
      cluster_id: number;
      label: string;
      size: number;
      profile?: Profile;
      revenue_total?: string;
    }[];
  };
};
