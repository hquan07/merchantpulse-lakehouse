import type { CdcProducerStatus } from "@/lib/types";

export function CdcProducer({
  producer,
}: {
  producer?: CdcProducerStatus | null;
}) {
  if (!producer) return null;
  return (
    <p
      className={`feedback ${producer.status === "running" ? "" : "warning"}`}
      role="status"
    >
      {producer.message}
      {producer.status === "running" &&
        producer.batch_size &&
        producer.interval_seconds && (
          <>
            {" "}
            {producer.batch_size} giao dịch/lô · cách ít nhất{" "}
            {producer.interval_seconds} giây
            {producer.hourly_limit
              ? ` · tối đa ${producer.hourly_limit} giao dịch/giờ`
              : ""}
            .
          </>
        )}{" "}
      Tự làm mới chỉ đọc lại dữ liệu CDC.
    </p>
  );
}
