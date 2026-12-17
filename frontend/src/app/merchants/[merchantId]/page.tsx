import { MerchantProfile } from "@/components/merchant-profile";
import { Insights } from "@/components/insights";
export default async function Page({
  params,
}: {
  params: Promise<{ merchantId: string }>;
}) {
  const { merchantId } = await params;
  return (
    <>
      <MerchantProfile merchantId={merchantId} />
      <Insights merchantId={merchantId} />
    </>
  );
}
