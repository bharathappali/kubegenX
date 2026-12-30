import { useState } from "react";
import { Icon } from "./icons";

export function CopyLine({ label, value }: { label: string; value: string }) {
  const [done, setDone] = useState(false);
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(value);
      setDone(true);
      window.setTimeout(() => setDone(false), 1200);
    } catch {
      setDone(false);
    }
  };
  return (
    <div className="copy-line">
      <span className="copy-label">{label}</span>
      <div className="copy-row">
        <span className="copy-value">{value}</span>
        <button type="button" className="icon-btn" aria-label={done ? "Copied" : `Copy ${label}`} title={done ? "Copied" : "Copy"} onClick={() => void copy()}>
          {done ? "✓" : <Icon name="copy" />}
        </button>
      </div>
    </div>
  );
}
