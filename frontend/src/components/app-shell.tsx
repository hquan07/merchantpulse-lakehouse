"use client";
import Link from "next/link";
import { UserMenu } from "./auth-gate";
import { FreshnessCenter } from "./freshness-center";
import { usePathname, useSearchParams } from "next/navigation";
import { useRef, useState } from "react";
import {
  Activity,
  BarChart3,
  Building2,
  ChevronLeft,
  ChevronRight,
  CreditCard,
  LayoutDashboard,
  MapPin,
  Menu,
  X,
} from "lucide-react";
import { names, routes } from "@/lib/screens";
import { navigationQuery } from "@/lib/filters";
import type { Tab } from "@/lib/types";
const icons = {
  overview: LayoutDashboard,
  sales: BarChart3,
  merchant: Building2,
  region: MapPin,
  pos: CreditCard,
};
export function AppShell({ children }: { children: React.ReactNode }) {
  const pathname = usePathname(),
    search = useSearchParams();
  const [collapsed, setCollapsed] = useState(false);
  const drawer = useRef<HTMLDialogElement>(null);
  const navigation = (mobile = false) => (
    <nav aria-label={mobile ? "Điều hướng di động" : "Điều hướng chính"}>
      {(Object.keys(routes) as Tab[]).map((tab) => {
        const Icon = icons[tab];
        const active =
          pathname === routes[tab] ||
          (tab === "merchant" && pathname.startsWith("/merchants/"));
        return (
          <Link
            title={names[tab]}
            key={tab}
            href={`${routes[tab]}?${navigationQuery(tab, new URLSearchParams(search.toString()))}`}
            aria-current={active ? "page" : undefined}
            onClick={() => drawer.current?.close()}
          >
            <Icon size={20} />
            <span>{names[tab]}</span>
          </Link>
        );
      })}
      <Link
        href="/insights"
        onClick={() => drawer.current?.close()}
        aria-current={pathname === "/insights" ? "page" : undefined}
      >
        <Activity size={20} />
        <span>Phân tích merchant</span>
      </Link>
    </nav>
  );
  return (
    <div className="app-shell" data-collapsed={collapsed}>
      <a className="skip-link" href="#main">
        Đến nội dung
      </a>
      <aside className="sidebar">
        <Link
          href="/overview"
          className="brand"
          aria-label="MerchantPulse tổng quan"
        >
          <Activity />
          <span>
            Merchant<span className="accent">Pulse</span>
            <small>PAYMENT INTELLIGENCE</small>
          </span>
        </Link>
        <p className="nav-caption">KHÔNG GIAN PHÂN TÍCH</p>
        {navigation()}
        <div className="sidebar-bottom">
          <div className="local-status">
            <i /> Báo cáo lakehouse
          </div>
          <button
            className="collapse"
            onClick={() => setCollapsed(!collapsed)}
            aria-label={collapsed ? "Mở rộng menu" : "Thu gọn menu"}
          >
            {collapsed ? (
              <ChevronRight size={18} />
            ) : (
              <>
                <ChevronLeft size={18} />
                <span>Thu gọn</span>
              </>
            )}
          </button>
        </div>
      </aside>
      <div className="workspace">
        <header className="topbar">
          <button
            className="mobile-menu icon-button"
            aria-label="Mở menu"
            onClick={() => drawer.current?.showModal()}
          >
            <Menu />
          </button>
          <span className="breadcrumb">
            MerchantPulse <span>/</span> Analytics workspace
          </span>
          <div className="topbar-tools">
            <FreshnessCenter />
            <span className="readonly">
              <span /> Chỉ đọc
            </span>
            <UserMenu />
          </div>
        </header>
        <main id="main" tabIndex={-1}>
          {children}
        </main>
        <footer>
          MerchantPulse · Thanh toán, nhìn rõ hơn.
          <span>Asia/Ho_Chi_Minh · VND</span>
        </footer>
      </div>
      <dialog
        className="mobile-drawer"
        aria-label="Điều hướng MerchantPulse"
        ref={drawer}
        onClick={(e) => {
          if (e.target === drawer.current) drawer.current.close();
        }}
      >
        <div className="drawer-head">
          <strong>MerchantPulse</strong>
          <button
            className="icon-button"
            aria-label="Đóng menu"
            onClick={() => drawer.current?.close()}
          >
            <X />
          </button>
        </div>
        {navigation(true)}
      </dialog>
    </div>
  );
}
