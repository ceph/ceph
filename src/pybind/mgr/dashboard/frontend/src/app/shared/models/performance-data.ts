import { ChartPoint } from './area-chart-point';

export interface PerformanceData {
  [PerformanceType.IOPS]: ChartPoint[];
  [PerformanceType.Latency]: ChartPoint[];
  [PerformanceType.Throughput]: ChartPoint[];
}

export enum StorageType {
  Filesystem = 'Filesystem',
  Block = 'Block',
  Object = 'Object',
  All = 'All'
}

export enum PerformanceType {
  IOPS = 'iops',
  Latency = 'latency',
  Throughput = 'throughput'
}

enum Units {
  IOPS = '',
  Latency = 'ms',
  Throughput = 'B/s'
}

export const METRIC_UNIT_MAP: Record<PerformanceType, string> = {
  [PerformanceType.Latency]: Units.Latency,
  [PerformanceType.Throughput]: Units.Throughput,
  [PerformanceType.IOPS]: Units.IOPS
};
