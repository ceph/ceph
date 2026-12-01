import { Component, OnInit } from '@angular/core';

import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import { CellTemplate } from '~/app/shared/enum/cell-template.enum';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { SharedModule } from '~/app/shared/shared.module';

@Component({
  selector: 'cd-services-log',
  standalone: true,
  imports: [SharedModule],
  templateUrl: './services-log.component.html',
  styleUrl: './services-log.component.scss'
})
export class ServicesLogComponent extends ListWithDetails implements OnInit {
  columns: CdTableColumn[] = [];
  data = [
    {
      timestamp: '2026-03-01 10:15:22',
      service: 'mgr',
      message:
        'Manager daemon started successfully. Manager daemon started successfully. Manager daemon started successfully. Manager daemon started successfully.',
      priority: 'INF',
      host: 'node-1'
    },
    {
      timestamp: '2026-03-01 10:16:05',
      service: 'osd.0',
      message: 'OSD marked up after restart',
      priority: 'INF',
      host: 'node-2'
    },
    {
      timestamp: '2026-03-01 10:17:41',
      service: 'mon.a',
      message: 'Monitor election completed',
      priority: 'WRN',
      host: 'node-1'
    },
    {
      timestamp: '2026-03-01 10:18:09',
      service: 'rgw',
      message: 'Failed to bind RGW frontend port',
      priority: 'ERR',
      host: 'node-3'
    }
  ];

  // Explicit constructor required for standalone DI when extending ListWithDetails
  // (NG2006: base class has an injectable ctor but no Angular decorator).
  constructor() {
    super();
  }

  ngOnInit() {
    this.columns = [
      { prop: 'timestamp', name: $localize`Timestamp`, flexGrow: 1 },
      { prop: 'service', name: $localize`Service`, flexGrow: 1 },
      {
        prop: 'message',
        name: $localize`Message`,
        flexGrow: 2,
        cellTransformation: CellTemplate.truncate,
        customTemplateConfig: {
          length: 48,
          omission: '...'
        }
      },
      { prop: 'priority', name: $localize`Priority`, flexGrow: 1 },
      { prop: 'host', name: $localize`Host`, flexGrow: 1 }
    ];
  }
}
