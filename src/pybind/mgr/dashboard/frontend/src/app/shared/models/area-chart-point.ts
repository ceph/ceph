export interface ChartPoint {
  timestamp: Date;
  values: Record<string, number | null>;
}
