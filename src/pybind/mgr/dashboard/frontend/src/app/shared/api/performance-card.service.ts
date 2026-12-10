import { inject, Injectable } from '@angular/core';
import { PrometheusService } from './prometheus.service';
import { PerformanceData } from '../models/performance-data';
import { AllStoragetypesQueries } from '../enum/dashboard-promqls.enum';
import { map } from 'rxjs/operators';
import { Observable } from 'rxjs';
import { ChartPoint } from '../models/area-chart-point';

@Injectable({
  providedIn: 'root'
})
export class PerformanceCardService {
  private prometheusService = inject(PrometheusService);

  getChartData(time: { start: number; end: number; step: number }): Observable<PerformanceData> {
    return this.prometheusService.getRangeQueriesData(time, AllStoragetypesQueries, true).pipe(
      map((raw) => {
        const chartData = this.convertPerformanceData(raw, time.step);

        return {
          iops: chartData.iops.length
            ? chartData.iops
            : [{ timestamp: new Date(), values: { 'Read IOPS': 0, 'Write IOPS': 0 } }],

          latency: chartData.latency,

          throughput: chartData.throughput.length
            ? chartData.throughput
            : [{ timestamp: new Date(), values: { 'Read Throughput': 0, 'Write Throughput': 0 } }]
        };
      })
    );
  }

  convertPerformanceData(raw: any, step: number): PerformanceData {
    return {
      iops: this.mergeSeries(
        this.toSeries(raw?.READIOPS || [], 'Read IOPS'),
        this.toSeries(raw?.WRITEIOPS || [], 'Write IOPS')
      ),
      latency: this.mergeSeries(
        this.toSeries(raw?.READLATENCY || [], 'Read Latency', step),
        this.toSeries(raw?.WRITELATENCY || [], 'Write Latency', step)
      ),
      throughput: this.mergeSeries(
        this.toSeries(raw?.READCLIENTTHROUGHPUT || [], 'Read Throughput'),
        this.toSeries(raw?.WRITECLIENTTHROUGHPUT || [], 'Write Throughput')
      )
    };
  }

  toSeries(metric: [number, string][], label: string, step?: number): ChartPoint[] {
    const points: ChartPoint[] = [];
    for (const [index, [ts, value]] of metric.entries()) {
      points.push({ timestamp: new Date(ts * 1000), values: { [label]: Number(value) } });
      // A null at the first missed evaluation breaks the line across an idle window.
      if (step && metric[index + 1]?.[0] > ts + step) {
        points.push({ timestamp: new Date((ts + step) * 1000), values: { [label]: null } });
      }
    }
    return points;
  }

  mergeSeries(...series: ChartPoint[][]): ChartPoint[] {
    const map = new Map<number, ChartPoint>();

    for (const items of series) {
      for (const item of items) {
        const time = item.timestamp.getTime();

        if (!map.has(time)) {
          map.set(time, {
            timestamp: item.timestamp,
            values: { ...item.values }
          });
        } else {
          Object.assign(map.get(time).values, item.values);
        }
      }
    }

    return [...map.values()].sort((a, b) => a.timestamp.getTime() - b.timestamp.getTime());
  }
}
