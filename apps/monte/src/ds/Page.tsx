import type { ReactNode } from "react";
import "./Page.css";

/**
 * A page's title, with what it is (subtitle), where it sits (eyebrow) and
 * what can be done (actions). Compact: one line, title and subtitle side by
 * side, for pages whose content should start high (a strategy).
 */
export function PageHeader({ eyebrow, title, subtitle, actions, compact }: {
  eyebrow?: ReactNode;
  compact?: boolean;
  title: ReactNode;
  subtitle?: ReactNode;
  actions?: ReactNode;
}) {
  return (
    <header className={compact ? "ds-page-header ds-page-header--compact" : "ds-page-header"}>
      <div className="ds-page-header__titles">
        {eyebrow ? <div className="ds-page-header__eyebrow">{eyebrow}</div> : null}
        <h1 className="ds-page-header__title">{title}</h1>
        {subtitle ? <div className="ds-page-header__subtitle">{subtitle}</div> : null}
      </div>
      {actions ? <div className="ds-page-header__actions">{actions}</div> : null}
    </header>
  );
}

/** A small heading over a group of things: a list, a set of settings, a menu. */
export function SectionLabel({ as: Tag = "div", className, children }: { as?: "div" | "h2" | "h3"; className?: string; children: ReactNode }) {
  return <Tag className={className ? `ds-section-label ${className}` : "ds-section-label"}>{children}</Tag>;
}

export function Stack({ gap = 4, children }: { gap?: 2 | 3 | 4 | 5 | 6 | 8; children: ReactNode }) {
  return <div className="ds-stack" style={{ ["--stack-gap" as string]: `var(--space-${gap})` }}>{children}</div>;
}
