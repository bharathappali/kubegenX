import { useEffect, useState } from "react";
import { Button, Group, Modal, SegmentedControl, Select, Stack, Switch, Text, TextInput } from "@mantine/core";
import { api } from "./api";
import { CopyLine } from "./copyline";

interface RosFile {
  name: string;
  rows: number;
}

interface RosPreview {
  type: string;
  header: string[];
  rows: string[][];
  totalRows: number;
  truncated: boolean;
  files: RosFile[];
}

interface Paged {
  pages?: number;
}

// stamp is the value of a datetime-local field, in UTC.
function stamp(d: Date): string {
  return d.toISOString().slice(0, 16);
}

// allPages reads every page of a session list.
async function allPages<T extends Paged>(url: string, pick: (r: T) => string[]): Promise<string[]> {
  const out: string[] = [];
  for (let page = 1, pages = 1; page <= pages; page++) {
    const r = await api<T>(`${url}?page=${page}`);
    out.push(...pick(r));
    pages = r.pages ?? 1;
  }
  return out;
}

export function RosCsvExport({ base, start, end }: { base: string; start: Date; end: Date }) {
  const first = stamp(start);
  const last = stamp(end);
  const [type, setType] = useState("container");
  const [from, setFrom] = useState(first);
  const [to, setTo] = useState(last);
  const [namespace, setNamespace] = useState<string | null>(null);
  const [workload, setWorkload] = useState<string | null>(null);
  const [granularity, setGranularity] = useState("pod");
  const [targz, setTargz] = useState(false);
  const [namespaces, setNamespaces] = useState<string[]>([]);
  const [workloads, setWorkloads] = useState<string[]>([]);
  const [preview, setPreview] = useState<RosPreview | null>(null);
  const [busy, setBusy] = useState("");
  const [error, setError] = useState("");

  useEffect(() => {
    let stop = false;
    allPages<Paged & { namespaces?: string[] }>(`${base}/namespaces`, (r) => r.namespaces ?? [])
      .then((names) => { if (!stop) setNamespaces(names); })
      .catch((e: Error) => { if (!stop) setError(e.message); });
    return () => { stop = true; };
  }, [base]);

  useEffect(() => {
    setWorkload(null);
    setWorkloads([]);
    if (!namespace) return;
    let stop = false;
    allPages<Paged & { workloads?: { name: string }[] }>(
      `${base}/namespaces/${encodeURIComponent(namespace)}/workloads`,
      (r) => (r.workloads ?? []).map((w) => w.name),
    )
      .then((names) => { if (!stop) setWorkloads(names); })
      .catch((e: Error) => { if (!stop) setError(e.message); });
    return () => { stop = true; };
  }, [base, namespace]);

  const container = type === "container";
  const params = new URLSearchParams({ type });
  if (from && from !== first) params.set("start", `${from.slice(0, 16)}:00Z`);
  if (to && to !== last) params.set("end", `${to.slice(0, 16)}:00Z`);
  if (namespace) params.set("namespace", namespace);
  if (container && namespace && workload) params.set("workload", workload);
  if (container && granularity !== "pod") params.set("granularity", granularity);
  if (targz) params.set("package", "targz");
  const url = `${base}/ros-csv?${params}`;

  const run = async (what: string, work: () => Promise<void>) => {
    setBusy(what);
    setError("");
    try {
      await work();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Could not export the CSV");
    } finally {
      setBusy("");
    }
  };

  const show = () => run("preview", async () => {
    setPreview(await api<RosPreview>(`${url}&preview=true`));
  });

  // The file list is checked first, so a refused export shows its reason here
  // and does not open an error page.
  const download = () => run("download", async () => {
    await api(`${base}/ros-csv/files?${params}`);
    const link = document.createElement("a");
    link.href = url;
    link.download = "";
    document.body.appendChild(link);
    link.click();
    link.remove();
  });

  return (
    <section className="ros-csv" aria-label="ROS CSV export">
      <span className="copy-label">ROS CSV export</span>
      <Text size="sm">15-minute windows in the cost-operator ROS format, whatever the session interval.</Text>
      <Stack gap="xs" mt={8}>
        <SegmentedControl
          size="xs"
          aria-label="ROS CSV type"
          value={type}
          onChange={setType}
          data={[{ label: "Container", value: "container" }, { label: "Namespace", value: "namespace" }]}
        />
        <TextInput size="xs" label="Start (UTC)" type="datetime-local" min={first} max={last} value={from} onChange={(e) => setFrom(e.currentTarget.value)} />
        <TextInput size="xs" label="End (UTC)" type="datetime-local" min={first} max={last} value={to} onChange={(e) => setTo(e.currentTarget.value)} />
        <Select size="xs" label="Namespace" placeholder="All" data={namespaces} value={namespace} onChange={setNamespace} searchable clearable limit={100} />
        {container ? (
          <>
            <Select
              size="xs"
              label="Workload"
              placeholder={namespace ? "All" : "Pick a namespace first"}
              data={workloads}
              value={workload}
              onChange={setWorkload}
              disabled={!namespace}
              searchable
              clearable
              limit={100}
            />
            <Select
              size="xs"
              label="Granularity"
              data={[{ label: "Per pod", value: "pod" }, { label: "Per workload", value: "workload" }]}
              value={granularity}
              onChange={(v) => setGranularity(v || "pod")}
              allowDeselect={false}
            />
          </>
        ) : null}
        <Switch size="xs" color="mint" label="Package as tar.gz with manifest.json" checked={targz} onChange={(e) => setTargz(e.currentTarget.checked)} />
        {targz ? <Text size="sm">The archive holds both the container and the namespace files.</Text> : null}
        <Group gap={6}>
          <Button size="xs" variant="default" loading={busy === "preview"} disabled={busy !== ""} onClick={() => void show()}>Preview</Button>
          <Button size="xs" color="mint" c="#1B2430" loading={busy === "download"} disabled={busy !== ""} onClick={() => void download()}>{targz ? "Download tar.gz" : "Download CSV"}</Button>
        </Group>
        {error ? <p className="ros-error" role="alert">{error}</p> : null}
      </Stack>
      <CopyLine label="ROS CSV URL" value={url} />
      <Modal opened={preview !== null} onClose={() => setPreview(null)} title={`ROS ${preview?.type ?? ""} CSV`} size="90%" centered>
        {preview ? (
          <>
            <Text size="sm">
              {`First ${preview.rows.length.toLocaleString("en-GB")} of ${preview.totalRows.toLocaleString("en-GB")} rows · ${preview.files.map((f) => f.name).join(", ")}`}
            </Text>
            <div className="table-wrap ros-preview">
              <table>
                <thead><tr>{preview.header.map((h) => <th key={h}>{h}</th>)}</tr></thead>
                <tbody>{preview.rows.map((r, i) => <tr key={i}>{r.map((v, j) => <td key={preview.header[j]}>{v}</td>)}</tr>)}</tbody>
              </table>
            </div>
          </>
        ) : null}
      </Modal>
    </section>
  );
}
