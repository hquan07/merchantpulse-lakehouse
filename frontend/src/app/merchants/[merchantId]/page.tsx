import { MerchantProfile } from "@/components/merchant-profile";
export default async function Page({
  params,
}: {
  params: Promise<{ merchantId: string }>;
}) {
  const { merchantId } = await params;
  return (
    <>
      <MerchantProfile merchantId={merchantId} />
    </>
  );
}
