import type { Metadata } from "next";
import { Suspense } from "react";
import { AppShell } from "@/components/app-shell";
import { AuthGate } from "@/components/auth-gate";
import "./globals.css";
export const metadata: Metadata = {
  title: "MerchantPulse | Thanh toán & hiệu quả kinh doanh",
  description: "Dashboard MerchantPulse đọc dữ liệu lakehouse.",
};
export default function RootLayout({
  children,
}: {
  children: React.ReactNode;
}) {
  return (
    <html lang="vi">
      <body>
        <Suspense fallback={<p className="loading">Đang mở MerchantPulse…</p>}>
          <AuthGate>
            <AppShell>{children}</AppShell>
          </AuthGate>
        </Suspense>
      </body>
    </html>
  );
}
