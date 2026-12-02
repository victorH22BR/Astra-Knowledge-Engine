import { useState } from "react";
import {
  BookOpen,
  Boxes,
  Database,
  FileText,
  LayoutDashboard,
  Menu,
  Network,
  Settings,
  Sparkles,
  X,
} from "lucide-react";
import HealthPanel from "./components/HealthPanel";
import DocumentsPage from "./components/DocumentsPage";
import IndexingPage from "./components/IndexingPage";
import SourcesPage from "./components/SourcesPage";

const navigation = [
  { label: "Overview", icon: LayoutDashboard },
  { label: "Knowledge Sources", icon: Network },
  { label: "Documents", icon: FileText },
  { label: "Indexing", icon: Database },
  { label: "Knowledge Explorer", icon: Boxes },
  { label: "AI Assistant", icon: Sparkles },
  { label: "Settings", icon: Settings },
];

export default function App() {
  const [activePage, setActivePage] = useState("Overview");
  const [menuOpen, setMenuOpen] = useState(false);

  return (
    <div className="min-h-screen bg-canvas text-ink">
      <aside
        aria-label="Main navigation"
        className={`fixed inset-y-0 left-0 z-20 flex w-64 flex-col border-r border-slate-200 bg-white transition-transform md:translate-x-0 ${
          menuOpen ? "translate-x-0" : "-translate-x-full"
        }`}
      >
        <div className="flex h-20 items-center justify-between border-b border-slate-100 px-6">
          <a
            className="flex items-center gap-3 rounded focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent"
            href="#overview"
            onClick={() => setActivePage("Overview")}
          >
            <span className="grid h-9 w-9 place-items-center rounded-xl bg-accent text-sm font-bold text-white">
              A
            </span>
            <span className="text-sm font-semibold tracking-tight">
              Astra Knowledge
            </span>
          </a>
          <button
            aria-label="Close navigation"
            className="rounded p-2 text-muted hover:bg-slate-100 md:hidden"
            onClick={() => setMenuOpen(false)}
          >
            <X aria-hidden="true" className="h-5 w-5" />
          </button>
        </div>
        <nav aria-label="Primary navigation" className="space-y-1 px-3 py-6">
          {navigation.map(({ label, icon: Icon }) => (
            <button
              aria-current={activePage === label ? "page" : undefined}
              className={`flex w-full items-center gap-3 rounded-lg px-3 py-2.5 text-left text-sm transition-colors focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent ${
                activePage === label
                  ? "bg-emerald-50 font-semibold text-accent"
                  : "text-slate-600 hover:bg-slate-50 hover:text-ink"
              }`}
              key={label}
              onClick={() => {
                setActivePage(label);
                setMenuOpen(false);
              }}
            >
              <Icon aria-hidden="true" className="h-[18px] w-[18px]" />
              {label}
            </button>
          ))}
        </nav>
        <div className="mt-auto border-t border-slate-100 px-6 py-5">
          <p className="text-xs text-muted">Local-first knowledge workspace</p>
        </div>
      </aside>

      {menuOpen && (
        <button
          aria-label="Close navigation overlay"
          className="fixed inset-0 z-10 bg-slate-950/30 md:hidden"
          onClick={() => setMenuOpen(false)}
        />
      )}

      <div className="md:pl-64">
        <header className="sticky top-0 z-10 flex h-20 items-center justify-between border-b border-slate-200 bg-white/90 px-5 backdrop-blur md:px-10">
          <div className="flex items-center gap-3">
            <button
              aria-expanded={menuOpen}
              aria-label="Open navigation"
              className="rounded-lg p-2 text-slate-600 hover:bg-slate-100 md:hidden"
              onClick={() => setMenuOpen(true)}
            >
              <Menu aria-hidden="true" className="h-5 w-5" />
            </button>
            <div>
              <p className="text-xs font-medium uppercase tracking-[0.14em] text-muted">
                Astra Knowledge Engine
              </p>
              <h1 className="mt-1 text-lg font-semibold tracking-tight">
                {activePage}
              </h1>
            </div>
          </div>
          <div
            aria-label="Local application"
            className="hidden items-center gap-2 text-xs text-muted sm:flex"
          >
            <span className="h-2 w-2 rounded-full bg-emerald-500" />
            Running locally
          </div>
        </header>

        <main className="mx-auto max-w-6xl px-5 py-8 md:px-10 md:py-10">
          {activePage === "Overview" ? (
            <>
              <section className="mb-8 max-w-2xl">
                <div className="mb-3 inline-flex items-center gap-2 rounded-full bg-emerald-50 px-3 py-1.5 text-xs font-semibold text-accent">
                  <BookOpen aria-hidden="true" className="h-3.5 w-3.5" />
                  YOUR PRIVATE KNOWLEDGE WORKSPACE
                </div>
                <h2 className="text-3xl font-semibold tracking-tight text-ink">
                  Welcome to Astra
                </h2>
                <p className="mt-2 text-base leading-7 text-muted">
                  Your local-first foundation for trusted knowledge. Service
                  status is shown below.
                </p>
              </section>
              <HealthPanel />
            </>
          ) : activePage === "Knowledge Sources" ? (
            <SourcesPage />
          ) : activePage === "Documents" ? (
            <DocumentsPage />
          ) : activePage === "Indexing" ? (
            <IndexingPage />
          ) : (
            <section className="panel max-w-2xl">
              <p className="text-xs font-semibold uppercase tracking-[0.14em] text-accent">
                Not available yet
              </p>
              <h2 className="mt-2 text-xl font-semibold text-ink">
                {activePage}
              </h2>
              <p className="mt-2 text-sm text-muted">
                Coming in a future phase.
              </p>
            </section>
          )}
        </main>
      </div>
    </div>
  );
}
