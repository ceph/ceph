import {
  ChangeDetectorRef,
  Component,
  OnDestroy,
  OnInit,
  TemplateRef,
  ViewChild
} from '@angular/core';

import { ConfigurationService } from '~/app/shared/api/configuration.service';
import { ListWithDetails } from '~/app/shared/classes/list-with-details.class';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { TableComponent } from '~/app/shared/datatable/table/table.component';
import { CellTemplate } from '~/app/shared/enum/cell-template.enum';
import { Icons } from '~/app/shared/enum/icons.enum';
import { CdTableAction } from '~/app/shared/models/cd-table-action';
import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import { CdTableColumnSelectedFilter } from '~/app/shared/models/cd-table-column-filter';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { Permission } from '~/app/shared/models/permissions';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { ConfigurationOption } from '~/app/shared/services/configuration-resource-state.service';
import { ConfigurationListStateService } from './configuration-list-state.service';

const RGW = 'rgw';
const COLLAPSED_VALUE_LIMIT = 5;

@Component({
  selector: 'cd-configuration',
  templateUrl: './configuration.component.html',
  styleUrls: ['./configuration.component.scss'],
  standalone: false
})
export class ConfigurationComponent extends ListWithDetails implements OnInit, OnDestroy {
  permission: Permission;
  tableActions: CdTableAction[];
  data: any[] = [];
  icons = Icons;
  columns: CdTableColumn[];
  selection = new CdTableSelection();
  collapsedValueLimit = COLLAPSED_VALUE_LIMIT;
  // Keyed by option name: the table periodically re-fetches and replaces row objects.
  private expandedValueLists = new Set<string>();
  filters: CdTableColumn[] = [
    {
      name: $localize`Modified`,
      prop: 'modified',
      filterOptions: [$localize`yes`, $localize`no`],
      filterInitValue: $localize`yes`,
      filterPredicate: (row, value) => {
        if (value === 'yes' && row.hasOwnProperty('value')) {
          return true;
        }

        if (value === 'no' && !row.hasOwnProperty('value')) {
          return true;
        }

        return false;
      }
    },
    {
      name: $localize`Level`,
      prop: 'level',
      filterOptions: ['basic', 'advanced', 'dev'],
      filterPredicate: (row, value) => {
        enum Level {
          basic = 0,
          advanced = 1,
          dev = 2
        }

        const levelVal = Level[value];

        return Level[row.level] <= levelVal;
      }
    },
    {
      name: $localize`Service`,
      prop: 'services',
      filterOptions: ['mon', 'mgr', 'osd', 'mds', 'common', 'mds_client', 'rgw'],
      filterPredicate: (row, value) => {
        return row.services.includes(value);
      }
    },
    {
      name: $localize`Source`,
      prop: 'source',
      filterOptions: ['mon', 'mgr_module'],
      filterPredicate: (row, value) => {
        if (!row.hasOwnProperty('source')) {
          return false;
        }
        return row.source.includes(value);
      }
    },
    {
      name: $localize`Module`,
      prop: 'module',
      filterOptions: ['cephadm'],
      filterPredicate: (row, value) => {
        if (value === 'cephadm') {
          return row.name?.startsWith('mgr/cephadm/');
        }
        return false;
      }
    },
    {
      name: $localize`Category`,
      prop: 'category',
      filterOptions: [$localize`certificate`],
      filterPredicate: (row, value) => {
        if (value === 'certificate') {
          return (
            row.name?.toLowerCase().includes('certificate') ||
            row.name?.toLowerCase().includes('cert') ||
            row.name?.toLowerCase().includes('ssl') ||
            row.name?.toLowerCase().includes('tls')
          );
        }
        return false;
      }
    }
  ];

  @ViewChild('confValTpl', { static: true })
  public confValTpl: TemplateRef<any>;
  @ViewChild('confFlagTpl')
  public confFlagTpl: TemplateRef<any>;
  @ViewChild(TableComponent)
  public table?: TableComponent;

  constructor(
    private authStorageService: AuthStorageService,
    private configurationService: ConfigurationService,
    private listStateService: ConfigurationListStateService,
    private cdr: ChangeDetectorRef,
    public actionLabels: ActionLabelsI18n
  ) {
    super();
    this.permission = this.authStorageService.getPermissions().configOpt;
    const getConfigOptUri = () =>
      this.selection.first() && `${encodeURIComponent(this.selection.first().name)}`;
    const editAction: CdTableAction = {
      permission: 'update',
      icon: Icons.edit,
      routerLink: () => `/configuration/edit/${getConfigOptUri()}`,
      name: this.actionLabels.EDIT,
      disable: () => !this.isEditable(this.selection)
    };
    this.tableActions = [editAction];
  }

  ngOnInit() {
    this.columns = [
      {
        canAutoResize: true,
        prop: 'name',
        name: $localize`Name`,
        cellTransformation: CellTemplate.routerLink
      },
      { prop: 'desc', name: $localize`Description`, cellClass: 'wrap' },
      {
        prop: 'value',
        name: $localize`Current value`,
        cellClass: 'wrap',
        cellTemplate: this.confValTpl
      },
      { prop: 'default', name: $localize`Default`, cellClass: 'wrap' },
      {
        prop: 'can_update_at_runtime',
        name: $localize`Editable`,
        cellTransformation: CellTemplate.checkIcon,
        flexGrow: 0.4,
        cellClass: 'text-center'
      }
    ];
  }

  ngOnDestroy(): void {
    if (!this.table) {
      return;
    }
    const selectedFilters: CdTableColumnSelectedFilter = {};
    this.table.columnFilters.forEach((filter) => {
      selectedFilters[filter.column.name] = filter.value?.raw;
    });
    this.listStateService.save({
      search: this.table.search || '',
      selectedFilters,
      currentPage: this.table.model?.currentPage || 1,
      pageLength: this.table.model?.pageLength || this.table.limit,
      scrollY: this.getScrollContainer()?.scrollTop ?? window.scrollY
    });
  }

  isValueListExpanded(row: ConfigurationOption): boolean {
    return !!row && this.expandedValueLists.has(row.name);
  }

  toggleValueList(row: ConfigurationOption, event?: Event) {
    // Don't let the click select/deselect the table row.
    event?.stopPropagation();
    if (this.expandedValueLists.has(row.name)) {
      this.expandedValueLists.delete(row.name);
    } else {
      this.expandedValueLists.add(row.name);
    }
  }

  updateSelection(selection: CdTableSelection) {
    this.selection = selection;
  }

  getConfigurationList(context: CdTableFetchDataContext) {
    this.configurationService.getConfigData().subscribe(
      (data: any) => {
        this.data = (Array.isArray(data) ? data : []).map((configOption: ConfigurationOption) => ({
          ...configOption,
          cdLink: `/configuration/${encodeURIComponent(configOption.name)}`
        }));
        this.restoreListState();
      },
      () => {
        context.error();
      }
    );
  }

  private restoreListState(): void {
    const savedState = this.listStateService.get();
    if (!savedState || !this.table) {
      return;
    }
    this.listStateService.clear();

    // Flush [data] binding so TableComponent.ngOnChanges -> useData() populates rows & filter options.
    this.cdr.detectChanges();

    this.table.search = savedState.search;
    this.table.columnFilters.forEach((filter) => {
      const raw = savedState.selectedFilters[filter.column.name];
      this.table.selectedFilters[filter.column.name] = raw;
      filter.value = raw !== undefined ? filter.options.find((opt) => opt.raw === raw) : undefined;
    });
    if (savedState.pageLength) {
      this.table.model.pageLength = savedState.pageLength;
      this.table.userConfig.limit = savedState.pageLength;
    }
    this.table.updateFilter();
    this.table.doSorting();
    const maxPage = Math.max(
      1,
      Math.ceil(this.table.rows.length / (this.table.model.pageLength || 1))
    );
    this.table.onPageChange(Math.min(Math.max(1, savedState.currentPage), maxPage));
    this.cdr.detectChanges();
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        const container = this.getScrollContainer();
        if (container) {
          container.scrollTop = savedState.scrollY;
        } else {
          window.scrollTo(0, savedState.scrollY);
        }
      });
    });
  }

  private getScrollContainer(): HTMLElement | null {
    return document.querySelector<HTMLElement>('div.container-fluid.h-100');
  }

  isEditable(selection: CdTableSelection): boolean {
    if (selection.selected.length !== 1) {
      return false;
    }
    if ((this.selection.selected[0].name as string).includes(RGW)) {
      return true;
    }
    return this.selection.selected[0].can_update_at_runtime;
  }
}
