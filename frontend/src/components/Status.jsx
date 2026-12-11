// Status colors are reserved for state and always come with an icon and a label.

const ICONS = {
  good: (
    <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true">
      <circle cx="8" cy="8" r="7" fill="var(--good)" />
      <path d="M4.8 8.2l2.1 2.1 4.3-4.4" stroke="#fff" strokeWidth="1.8" fill="none" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  ),
  warning: (
    <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true">
      <path d="M8 1.2l7 12.6H1z" fill="var(--warning)" />
      <path d="M8 6v3.6" stroke="#191919" strokeWidth="1.7" strokeLinecap="round" />
      <circle cx="8" cy="11.8" r="1" fill="#191919" />
    </svg>
  ),
  critical: (
    <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true">
      <circle cx="8" cy="8" r="7" fill="var(--critical)" />
      <path d="M5.5 5.5l5 5m0-5l-5 5" stroke="#fff" strokeWidth="1.8" strokeLinecap="round" />
    </svg>
  ),
  unknown: (
    <svg width="14" height="14" viewBox="0 0 16 16" aria-hidden="true">
      <circle cx="8" cy="8" r="6.2" fill="none" stroke="var(--text-secondary)" strokeWidth="1.6" />
      <path d="M5.5 8h5" stroke="var(--text-secondary)" strokeWidth="1.6" strokeLinecap="round" />
    </svg>
  ),
};

export function StatusTag({ level, children }) {
  return <span className={`status ${level}`}>{ICONS[level]}{children}</span>;
}

export function BrokerStatus({ status }) {
  if (status === 'ALIVE') return <StatusTag level="good">Alive</StatusTag>;
  if (status === 'UNAVAILABLE') return <StatusTag level="critical">Unavailable</StatusTag>;
  return <StatusTag level="unknown">Unknown</StatusTag>;
}

export function Empty({ children }) {
  return <div className="empty">{children}</div>;
}
