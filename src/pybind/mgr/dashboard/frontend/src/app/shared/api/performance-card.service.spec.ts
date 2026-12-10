import { of } from 'rxjs';
import { TestBed } from '@angular/core/testing';

import { PerformanceCardService } from './performance-card.service';
import { configureTestBed } from '~/testing/unit-test-helper';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { PrometheusService } from './prometheus.service';

describe('PerformanceCardService', () => {
  let service: PerformanceCardService;

  configureTestBed({
    imports: [HttpClientTestingModule]
  });

  beforeEach(() => {
    TestBed.configureTestingModule({
      providers: [
        {
          provide: PrometheusService,
          useValue: {
            getRangeQueriesData: jest.fn()
          }
        }
      ]
    });
    service = TestBed.inject(PerformanceCardService);
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should leave latency empty when no operations were observed', async () => {
    const prometheus = TestBed.inject(PrometheusService);
    jest.spyOn(prometheus, 'getRangeQueriesData').mockReturnValue(
      of<Record<string, [number, string][]>>({
        READLATENCY: [],
        WRITELATENCY: [],
        READIOPS: [[30, '2']],
        WRITEIOPS: [[30, '5']],
        READCLIENTTHROUGHPUT: [[30, '128']],
        WRITECLIENTTHROUGHPUT: [[30, '256']]
      })
    );
    const data = await service.getChartData({ start: 0, end: 600, step: 30 }).toPromise();
    expect(data.latency).toEqual([]);
    const timestamp = new Date(30000);
    expect(data.iops).toEqual([{ timestamp, values: { 'Read IOPS': 2, 'Write IOPS': 5 } }]);
    expect(data.throughput).toEqual([
      { timestamp, values: { 'Read Throughput': 128, 'Write Throughput': 256 } }
    ]);
  });

  describe('convertPerformanceData', () => {
    it('breaks only the idle direction while preserving a measured zero', () => {
      const { latency } = service.convertPerformanceData(
        {
          READLATENCY: [
            [30, '0'],
            [90, '3']
          ],
          WRITELATENCY: [
            [60, '2'],
            [90, '5']
          ]
        },
        30
      );
      expect(latency).toEqual([
        { timestamp: new Date(30000), values: { 'Read Latency': 0 } },
        { timestamp: new Date(60000), values: { 'Read Latency': null, 'Write Latency': 2 } },
        { timestamp: new Date(90000), values: { 'Read Latency': 3, 'Write Latency': 5 } }
      ]);
    });

    it('should convert raw performance data correctly', () => {
      const raw = {
        READIOPS: [
          [1609459200, '100'],
          [1609459260, '200']
        ],
        WRITEIOPS: [
          [1609459200, '50'],
          [1609459260, '75']
        ],
        READLATENCY: [
          [1609459200, '1.5'],
          [1609459260, '2.0']
        ],
        WRITELATENCY: [
          [1609459200, '2.5'],
          [1609459260, '3.0']
        ],
        READCLIENTTHROUGHPUT: [
          [1609459200, '1000'],
          [1609459260, '2000']
        ],
        WRITECLIENTTHROUGHPUT: [
          [1609459200, '500'],
          [1609459260, '750']
        ]
      };

      const result = service.convertPerformanceData(raw, 60);

      expect(result).toBeDefined();
      expect(result.iops).toBeDefined();
      expect(result.latency).toBeDefined();
      expect(result.throughput).toBeDefined();

      // Check iops data
      expect(result.iops.length).toBe(2);
      expect(result.iops[0].values['Read IOPS']).toBe(100);
      expect(result.iops[0].values['Write IOPS']).toBe(50);

      // Check latency data
      expect(result.latency.length).toBe(2);
      expect(result.latency[0].values['Read Latency']).toBe(1.5);
      expect(result.latency[0].values['Write Latency']).toBe(2.5);

      // Check throughput data
      expect(result.throughput.length).toBe(2);
      expect(result.throughput[0].values['Read Throughput']).toBe(1000);
      expect(result.throughput[0].values['Write Throughput']).toBe(500);
    });
  });

  describe('toSeries', () => {
    it('should convert metric array to series format', () => {
      const metric: [number, string][] = [
        [1609459200, '100'],
        [1609459260, '200']
      ];
      const label = 'Test Label';

      const result = (service as any).toSeries(metric, label);

      expect(result.length).toBe(2);
      expect(result[0].timestamp).toEqual(new Date(1609459200 * 1000));
      expect(result[0].values[label]).toBe(100);
      expect(result[1].timestamp).toEqual(new Date(1609459260 * 1000));
      expect(result[1].values[label]).toBe(200);
    });
  });

  describe('mergeSeries', () => {
    it('should merge multiple series into one', () => {
      const series1 = [
        {
          timestamp: new Date(1609459200000),
          values: { 'Series 1': 100 }
        },
        {
          timestamp: new Date(1609459260000),
          values: { 'Series 1': 200 }
        }
      ];
      const series2 = [
        {
          timestamp: new Date(1609459200000),
          values: { 'Series 2': 50 }
        },
        {
          timestamp: new Date(1609459260000),
          values: { 'Series 2': 75 }
        }
      ];

      const result = (service as any).mergeSeries(series1, series2);

      expect(result.length).toBe(2);
      expect(result[0].values['Series 1']).toBe(100);
      expect(result[0].values['Series 2']).toBe(50);
      expect(result[1].values['Series 1']).toBe(200);
      expect(result[1].values['Series 2']).toBe(75);
    });
  });
});
