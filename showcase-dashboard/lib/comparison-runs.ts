export interface RunTag { id: string; name: string; color: string }
export interface RunAnnotation { alias: string; tagIDs: string[] }
export interface RunMetadata {
  version: number;
  revision: number;
  tags: RunTag[];
  runs: Record<string, RunAnnotation>;
  comparisons?: { id: string; name: string; runIDs: string[] }[];
}
