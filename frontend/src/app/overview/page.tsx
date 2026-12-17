import { Dashboard } from "@/components/dashboard";
import { InsightsSummary } from "@/components/insights";
export default function Page() {
  return (
    <>
      <InsightsSummary />
      <Dashboard tab="overview" />
    </>
  );
}
