import {
  AfterContentInit,
  AfterViewInit,
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  ContentChild,
  ElementRef,
  EventEmitter,
  Input,
  OnChanges,
  OnDestroy,
  OnInit,
  Optional,
  Output,
  PipeTransform,
  SimpleChanges,
  TemplateRef,
  ViewChild
} from '@angular/core';
import { ActivatedRoute, NavigationEnd, Params, Router } from '@angular/router';

import { TableHeaderItem, TableItem, TableModel, TableRowSize } from 'carbon-components-angular';
import _ from 'lodash';
import { BehaviorSubject, Observable, of, Subject, Subscription } from 'rxjs';

import { TableStatus } from '~/app/shared/classes/table-status';
import { CellTemplate } from '~/app/shared/enum/cell-template.enum';
import { Icons, IconSize, EMPTY_STATE_IMAGE } from '~/app/shared/enum/icons.enum';

import { CdTableColumn } from '~/app/shared/models/cd-table-column';
import {
  CdTableActiveColumnFilter,
  CdTableColumnFilter,
  CdTableColumnFilterOption,
  CdTableColumnSelectedFilter,
  CdTableColumnStagedFilter,
  CdTableCustomColumnFilter
} from '~/app/shared/models/cd-table-column-filter';
import { CdTableColumnFiltersChange } from '~/app/shared/models/cd-table-column-filters-change';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { CdUserConfig } from '~/app/shared/models/cd-user-config';
import { TimerService } from '~/app/shared/services/timer.service';
import { TableActionsComponent } from '../table-actions/table-actions.component';
import { TableDetailDirective } from '../directives/table-detail.directive';
import { filter, map, take } from 'rxjs/operators';
import { CdSortDirection } from '../../enum/cd-sort-direction';
import { CdSortPropDir } from '../../models/cd-sort-prop-dir';
import { EditState } from '../../models/cd-table-editing';
import { CdFormGroup } from '../../forms/cd-form-group';
import { FormControl } from '@angular/forms';

const TABLE_LIST_LIMIT = 10;
const TABLE_SCROLL_STORAGE_PREFIX = 'cd-table-scroll:';
type TPaginationInput = { page: number; size: number; filteredData: any[] };
type TPaginationOutput = { start: number; end: number };

@Component({
  selector: 'cd-table',
  templateUrl: './table.component.html',
  styleUrls: ['./table.component.scss'],
  changeDetection: ChangeDetectionStrategy.OnPush,
  standalone: false
})
export class TableComponent
  implements AfterContentInit, AfterViewInit, OnInit, OnChanges, OnDestroy
{
  @ViewChild('tableCellBoldTpl', { static: true })
  tableCellBoldTpl: TemplateRef<any>;
  @ViewChild('sparklineTpl', { static: true })
  sparklineTpl: TemplateRef<any>;
  @ViewChild('routerLinkTpl', { static: true })
  routerLinkTpl: TemplateRef<any>;
  @ViewChild('checkIconTpl', { static: true })
  checkIconTpl: TemplateRef<any>;
  @ViewChild('perSecondTpl', { static: true })
  perSecondTpl: TemplateRef<any>;
  @ViewChild('executingTpl', { static: true })
  executingTpl: TemplateRef<any>;
  @ViewChild('classAddingTpl', { static: true })
  classAddingTpl: TemplateRef<any>;
  @ViewChild('tagTpl', { static: true })
  tagTpl: TemplateRef<any>;
  @ViewChild('mapTpl', { static: true })
  mapTpl: TemplateRef<any>;
  @ViewChild('truncateTpl', { static: true })
  truncateTpl: TemplateRef<any>;
  @ViewChild('timeAgoTpl', { static: true })
  timeAgoTpl: TemplateRef<any>;
  @ViewChild('rowDetailsTpl', { static: true })
  rowDetailsTpl: TemplateRef<any>;
  @ViewChild('rowSelectionTpl', { static: true })
  rowSelectionTpl: TemplateRef<any>;
  @ViewChild('pathTpl', { static: true })
  pathTpl: TemplateRef<any>;
  @ViewChild('tooltipTpl', { static: true })
  tooltipTpl: TemplateRef<any>;
  @ViewChild('copyTpl', { static: true })
  copyTpl: TemplateRef<any>;
  @ViewChild('defaultValueTpl', { static: true })
  defaultValueTpl: TemplateRef<any>;
  @ViewChild('rowDetailTpl', { static: true })
  rowDetailTpl: TemplateRef<any>;
  @ViewChild('tableActionTpl', { static: true })
  tableActionTpl: TemplateRef<any>;
  @ViewChild('editingTpl', { static: true })
  editingTpl: TemplateRef<any>;
  @ViewChild('redirectTpl', { static: true })
  redirectTpl: TemplateRef<any>;

  @ContentChild(TableDetailDirective) rowDetail!: TableDetailDirective;
  @ContentChild(TableActionsComponent) tableActions!: TableActionsComponent;

  private _headerTitle: string | TemplateRef<any>;
  isHeaderTitleString = false;

  @Input()
  set headerTitle(value: string | TemplateRef<any>) {
    this._headerTitle = value;
    this.isHeaderTitleString = typeof value === 'string';
  }

  @Input()
  headerDescription: string;
  // This is the array with the items to be shown.
  @Input()
  data: any[];
  // Each item -> { prop: 'attribute name', name: 'display name' }
  @Input()
  columns: CdTableColumn[];
  // Each item -> { prop: 'attribute name', dir: 'asc'||'desc'}
  @Input()
  sorts?: CdSortPropDir[];
  // Method used for setting column widths.
  @Input()
  columnMode? = 'flex';
  // Display only actions in header (make sure to disable toolHeader) and use ".only-table-actions"
  @Input()
  onlyActionHeader? = false;
  // Display the tool header, including reload button, pagination and search fields?
  @Input()
  toolHeader? = true;
  // Display search field inside tool header?
  @Input()
  searchField? = true;
  // Display the column visibility toggle button in the toolbar?
  @Input()
  showColumnToggle? = true;
  // Custom settings template rendered in the toolbar settings overflow menu.
  @Input()
  settingsTemplate?: TemplateRef<any>;
  // Placeholder text shown inside the Carbon toolbar search field.
  @Input()
  searchPlaceholder = $localize`Search`;
  // Accessible label for the Carbon toolbar search field.
  @Input()
  searchLabel = $localize`Search`;
  // ARIA label for the Carbon toolbar search field.
  @Input()
  searchAriaLabel = $localize`Search`;
  // Display the table header?
  @Input()
  header? = true;
  // Display the table footer?
  @Input()
  footer? = true;
  // Page size to show. Set to 0 to show unlimited number of rows.
  @Input()
  limit? = TABLE_LIST_LIMIT;
  @Input()
  maxLimit? = 9999;
  // Has the row details?
  @Input()
  hasDetails = false;

  @Input()
  showInlineActions = true;

  /**
   * Auto reload time in ms - per default every 5s
   * You can set it to 0, undefined or false to disable the auto reload feature in order to
   * trigger 'fetchData' if the reload button is clicked.
   * You can set it to a negative number to, on top of disabling the auto reload,
   * prevent triggering fetchData when initializing the table.
   */
  @Input()
  autoReload = 5000;

  // Which row property is unique for a row. If the identifier is not specified in any
  // column, then the property name of the first column is used. Defaults to 'id'.
  @Input()
  identifier = 'id';
  // If 'true', then the specified identifier is used anyway, although it is not specified
  // in any column. Defaults to 'false'.
  @Input()
  forceIdentifier = false;
  // Allows other components to specify which type of selection they want,
  // e.g. 'single' or 'multi'.
  @Input()
  selectionType: 'single' | 'multiClick' | 'singleRadio' = undefined;
  // By default selected item details will be updated on table refresh, if data has changed
  @Input()
  updateSelectionOnRefresh: 'always' | 'never' | 'onChange' = 'onChange';
  // By default expanded item details will be updated on table refresh, if data has changed
  @Input()
  updateExpandedOnRefresh: 'always' | 'never' | 'onChange' = 'onChange';

  @Input()
  autoSave = true;

  // Enable this in order to search through the JSON of any used object.
  @Input()
  searchableObjects = false;

  // Only needed to set if the classAddingTpl is used
  @Input()
  customCss?: { [css: string]: number | string | ((any: any) => boolean) };

  // Columns that aren't displayed but can be used as filters
  @Input()
  extraFilterableColumns: CdTableColumn[] = [];

  /*
  Used to set custom filters on the table.
  boolean - if you just want to enable custom filters with default settings
  string - if you want to enable custom filters and set a specific col prop to be used as filter name
  */
  @Input()
  customFilter: boolean | string = false;
  get isCustomFilterString(): boolean {
    return typeof this.customFilter === 'string';
  }

  isCustomFilterLabel(): boolean {
    return typeof this.customFilter === 'string';
  }

  @Input()
  status = new TableStatus();

  // Accessible name of the refresh button when the table status has no message
  readonly refreshLabel = $localize`Refresh`;

  // Support server-side pagination/sorting/etc.
  @Input()
  serverSide = false;

  /**
   * Persist search / page / limit / filters / customFilters in the current
   * route's query params so state survives reload and edit/detail navigation.
   * Enabled by default; set to `false` to opt out (e.g. modal/embedded tables).
   */
  @Input()
  preserveStateInRoute = true;

  @Input()
  size: TableRowSize = 'md';

  /*
  Only required when serverSide is enabled.
  It should be provided by the server via "X-Total-Count" HTTP Header
  */
  @Input()
  count = 0;

  /**
   * Use to change the colour layer you want to render the table at
   */
  @Input()
  layer: number;

  /**
   * Use to render table with a different theme than default one
   */
  @Input()
  theme: string;

  /**
   * Use to make the expandable row scrollable with max-height
   */
  @Input()
  scrollable: boolean = true;

  /**
   * Title to be displayed when there is no data
   */
  @Input()
  emptyStateTitle: string = $localize`No data available`;
  /**
   * Helper text to be displayed when there is no data
   */
  @Input()
  emptyStateMessage: string = $localize`There are currently no records to display.`;
  /**
   * Title to be displayed when a search term yields no matching rows.
   * Falls back to emptyStateTitle when unset.
   */
  @Input()
  searchEmptyStateTitle?: string;
  /**
   * Helper text to be displayed when a search term yields no matching rows.
   * Falls back to emptyStateMessage when unset.
   */
  @Input()
  searchEmptyStateMessage?: string;
  /**
   * Illustration image to be displayed when there is no data
   */
  @Input()
  emptyStateImage: string = EMPTY_STATE_IMAGE.default;

  /**
   * Should be a function to update the input data if undefined nothing will be triggered
   *
   * Sometimes it's useful to only define fetchData once.
   * Example:
   * Usage of multiple tables with data which is updated by the same function
   * What happens:
   * The function is triggered through one table and all tables will update
   */
  @Output()
  fetchData = new EventEmitter<CdTableFetchDataContext>();

  /**
   * This should be defined if you need access to the selection object.
   *
   * Each time the table selection changes, this will be triggered and
   * the new selection object will be sent.
   *
   * @memberof TableComponent
   */
  @Output()
  updateSelection = new EventEmitter();

  @Output()
  setExpandedRow = new EventEmitter();
  @Input()
  compactSearchField? = false;

  /**
   * This should be defined if you need access to the applied column filters.
   *
   * Each time the column filters changes, this will be triggered and
   * the column filters change event will be sent.
   *
   * @memberof TableComponent
   */
  @Output() columnFiltersChanged = new EventEmitter<CdTableColumnFiltersChange>();

  @Output()
  editSubmitAction = new EventEmitter<{
    state: { [field: string]: string };
    row: any;
  }>();

  @Output()
  isCellEditingEvent = new EventEmitter<boolean>();

  @Output()
  customFilterChange = new EventEmitter<CdTableCustomColumnFilter[]>();

  /**
   * Emits the changed column whenever the user shows/hides a column through
   * the column selector in the table toolbar.
   */
  @Output()
  columnVisibilityChange = new EventEmitter<CdTableColumn>();

  /**
   * Use this variable to access the selected row(s).
   */
  selection = new CdTableSelection();

  /**
   * Use this variable to access the expanded row
   */
  set expanded(value: any) {
    this._expanded = value;
    this.setExpandedRow.emit(value);
  }

  get expanded() {
    return this._expanded;
  }

  private _expanded: any = undefined;

  get sortable() {
    return !!this.userConfig?.sorts;
  }

  get noData() {
    return !this.rows?.length && !this.loadingIndicator;
  }

  get showSelectionColumn() {
    return this.selectionType === 'multiClick' || this.selectionType === 'singleRadio';
  }

  get enableSingleSelect() {
    return this.selectionType === 'single' || this.selectionType === 'singleRadio';
  }

  get headerTitle(): string | TemplateRef<any> {
    return this._headerTitle;
  }
  /**
   * Controls if all checkboxes are viewed as selected.
   */
  selectAllCheckbox = false;

  /**
   * Controls the indeterminate state of the header checkbox.
   */
  selectAllCheckboxSomeSelected = false;

  /**
   * To prevent making changes to the original columns list, that might change
   * how the table is renderer a second time, we now clone that list into a
   * local variable and only use the clone.
   */
  set localColumns(value: CdTableColumn[]) {
    this._localColumns = this.getTableColumnsWithNames(value);
  }

  get localColumns(): CdTableColumn[] {
    return this._localColumns;
  }

  private _localColumns: CdTableColumn[];

  model: TableModel = new TableModel();

  set tableColumns(value: CdTableColumn[]) {
    // In case a name is not provided set it to the prop name if present or an empty string
    const valuesWithNames = this.getTableColumnsWithNames(value);
    this._tableColumns = valuesWithNames;
    this._tableHeaders.next(valuesWithNames);
  }

  get tableColumns() {
    return this._tableColumns;
  }

  private _tableColumns: CdTableColumn[];

  get visibleColumns() {
    return this.localColumns?.filter?.((x) => !x.isHidden);
  }

  getTableColumnsWithNames(value: CdTableColumn[]): CdTableColumn[] {
    return value.map((col: CdTableColumn) =>
      col?.name ? col : { ...col, name: col?.prop ? this.deCamelCase(String(col?.prop)) : '' }
    );
  }

  deCamelCase(str: string): string {
    return str
      .replace(/([A-Z])/g, (match) => ` ${match}`)
      .replace(/^./, (match) => match.toUpperCase());
  }

  icons = Icons;
  iconSize = IconSize;
  cellTemplates: {
    [key: string]: TemplateRef<any>;
  } = {};
  search = '';

  get displayedEmptyStateTitle(): string {
    return this.search && this.searchEmptyStateTitle
      ? this.searchEmptyStateTitle
      : this.emptyStateTitle;
  }

  get displayedEmptyStateMessage(): string {
    return this.search && this.searchEmptyStateMessage
      ? this.searchEmptyStateMessage
      : this.emptyStateMessage;
  }

  set rows(value: any[]) {
    this._rows = value;
    this.doPagination({
      page: this.model.currentPage,
      size: this.model.pageLength,
      filteredData: value
    });
    this.model.totalDataLength = this.serverSide ? this.count : value?.length || 0;
  }

  get rows() {
    return this._rows;
  }

  private _rows: any[] = [];

  private _dataset = new BehaviorSubject<any[]>([]);

  private _tableHeaders = new BehaviorSubject<CdTableColumn[]>([]);

  private _subscriptions: Subscription = new Subscription();

  loadingIndicator = true;

  userConfig: CdUserConfig = {};
  tableName: string;
  localStorage = window.localStorage;
  private saveSubscriber: Subscription;
  private reloadSubscriber: Subscription;
  private updating = false;

  columnFilters: CdTableColumnFilter[] = [];
  selectedFilter: CdTableColumnFilter;
  get columnFiltered(): boolean {
    const hasStandardFilters = _.some(this.columnFilters, (filter: any) => {
      return filter.value !== undefined;
    });
    const hasCustomFilters = this.customFilters && this.customFilters.length > 0;

    return hasStandardFilters || hasCustomFilters;
  }
  customFilters: CdTableCustomColumnFilter[] = [];
  private nextFilterId = 0;
  private previousRows = new Map<string | number, TableItem[]>();
  private debouncedSearch = this.reloadData.bind(this);

  editingCells = new Set<string>();
  editStates: EditState = {};
  formGroup: CdFormGroup = new CdFormGroup({});

  openFilterPopover = false;
  stagedFilters: CdTableColumnStagedFilter = {};
  selectedFilters: CdTableColumnSelectedFilter = {};
  stagedCustomFilters: CdTableCustomColumnFilter[] = [];

  /** Column filter names whose default `filterInitValue` was explicitly cleared. */
  private clearedDefaultFilters = new Set<string>();
  /** Allow syncing to the route only after initial restore has finished. */
  private routeStateReady = false;
  /** 1-based page from the route; applied/clamped for client-side tables in useData(). */
  private pendingRoutePage: number | null = null;
  /** Stable list path used as the scroll sessionStorage key (e.g. `/configuration`). */
  private scrollBasePath: string | null = null;
  private pendingScrollRestore = false;

  get activeFilters() {
    const standard: CdTableActiveColumnFilter[] = this.columnFilters
      .filter((filter) => filter.value)
      .map((filter) => ({
        isCustom: false,
        id: `std_${filter.column.name}`,
        name: filter.column.name,
        value: filter.value.formatted,
        original: filter
      }));

    const custom: CdTableActiveColumnFilter[] = (this.customFilters || []).map((filter) => ({
      isCustom: true,
      id: `cst_${filter.id}`,
      name: filter.key,
      value: filter.value,
      original: filter
    }));

    return [...standard, ...custom];
  }

  get isApplyFilterDisabled(): boolean {
    return this.stagedCustomFilters.some((filter) => {
      const hasKey = !!filter.key?.trim();
      const hasValue = !!filter.value?.trim();

      // disable only if row is half-filled
      return hasKey !== hasValue;
    });
  }

  constructor(
    // private ngZone: NgZone,
    private cdRef: ChangeDetectorRef,
    private timerService: TimerService,
    private elementRef: ElementRef<HTMLElement>,
    @Optional() private router?: Router,
    @Optional() private route?: ActivatedRoute
  ) {}

  static prepareSearch(search: string) {
    search = search.toLowerCase().replace(/,/g, '');
    if (search.match(/['"][^'"]+['"]/)) {
      search = search.replace(/['"][^'"]+['"]/g, (match: string) => {
        return match.replace(/(['"])([^'"]+)(['"])/g, '$2').replace(/ /g, '+');
      });
    }
    return search.split(' ').filter((word) => word);
  }

  ngAfterContentInit(): void {
    // Projected table-actions don't inherit @Input from cd-table; wire preserve flag before view check.
    if (this.tableActions) {
      this.tableActions.preserveStateInRoute = this.preserveStateInRoute;
    }
  }

  ngAfterViewInit(): void {
    if (this.showInlineActions && this.tableActions?.dropDownActions?.length) {
      this.tableColumns = [
        ...this.tableColumns,
        {
          name: '',
          prop: '',
          className: 'w25',
          sortable: false,
          cellTemplate: this.tableActionTpl
        }
      ];
    }

    const tableHeadersSubscription = this._tableHeaders
      .pipe(
        map((values: CdTableColumn[]) =>
          values.map(
            (col: CdTableColumn) =>
              new TableHeaderItem({
                data: col?.headerTemplate ? { ...col } : col.name,
                title: col.name,
                template: col?.headerTemplate,
                // if cellClass is a function it cannot be called here as it requires table data to execute
                // instead if cellClass is a function it will be called and applied while parsing the data
                className: _.isString(col?.cellClass) ? `${col?.cellClass}` : `${col?.className}`,
                visible: !col.isHidden,
                sortable: _.isNil(col.sortable) ? true : col.sortable
              })
          )
        )
      )
      .subscribe({
        next: (values: TableHeaderItem[]) => (this.model.header = values)
      });

    const datasetSubscription = this._dataset
      .pipe(
        filter((values: any[]) => {
          if (!values?.length) {
            this.model.data = [];
            return false;
          }
          return true;
        })
      )
      .subscribe({
        next: (values) => {
          const datasets: TableItem[][] = values.map((val) => {
            const rowId = val?.id ?? val?.[this.identifier];
            const prevRow = this.previousRows.get(rowId);

            const newRow: TableItem[] = this.tableColumns.map((column, colIndex) => {
              const rowValue = _.get(val, column?.prop);

              const pipeTransform = () =>
                column?.prop ? column.pipe.transform(rowValue) : column.pipe.transform(val);

              let existingCell: TableItem | undefined = prevRow?.[colIndex];
              const oldValue = existingCell?.data?.value;

              const newValue = column.pipe ? pipeTransform() : rowValue;

              if (existingCell) {
                existingCell.data.row = val;
              }

              if (existingCell && !_.isEqual(oldValue, newValue)) {
                // here i am updating value in place
                existingCell.data.value = newValue;
                existingCell.data.column = { ...column, ...val };

                if (colIndex === 0 && this.hasDetails) {
                  existingCell.expandedData = val;
                  existingCell.expandedTemplate = this.rowDetailTpl;
                }
              }

              return (
                existingCell ??
                new TableItem({
                  selected: val,
                  data: {
                    value: newValue,
                    row: val,
                    column: { ...column, ...val }
                  },
                  template: column.cellTemplate || this.defaultValueTpl,
                  ...(colIndex === 0 && this.hasDetails
                    ? { expandedData: val, expandedTemplate: this.rowDetailTpl }
                    : {})
                })
              );
            });

            this.previousRows.set(rowId, newRow);
            return newRow;
          });
          // Only update  the data if actual row content changed
          const prevRaw = this.model.data.map((row) => row?.[0]?.data?.row);
          const newRaw = values;

          const dataChanged = !_.isEqual(prevRaw, newRaw);

          if (dataChanged || this.model.data.length !== datasets.length) {
            this.model.data = datasets;
          }
        }
      });

    const rowsExpandedSubscription = this.model.rowsExpandedChange.subscribe({
      next: (index: number) => {
        if (this.model.rowsExpanded.every((x) => !x)) {
          this.expanded = undefined;
        } else {
          this.expanded = _.get(this.model.data?.[index], [0, 'selected']);
          this.model.rowsExpanded = this.model.rowsExpanded.map(
            (_, rowIndex: number) => rowIndex === index
          );
        }
      }
    });

    const rowsChangeSubscription = this.model.rowsSelectedChange.subscribe(() =>
      this.updateSelectAllCheckbox()
    );
    const dataChangeSubscription = this.model.dataChange.subscribe(() => {
      this.updateSelectAllCheckbox();
    });

    this._subscriptions.add(tableHeadersSubscription);
    this._subscriptions.add(datasetSubscription);
    this._subscriptions.add(rowsExpandedSubscription);
    this._subscriptions.add(rowsChangeSubscription);
    this._subscriptions.add(dataChangeSubscription);
  }

  ngOnInit() {
    this.localColumns = _.clone(this.columns);
    // debounce reloadData method so that search doesn't run api requests
    // for every keystroke
    if (this.serverSide) {
      this.reloadData = _.throttle(this.reloadData.bind(this), 1000, {
        leading: true,
        trailing: false
      });
      this.debouncedSearch = _.debounce(this.reloadData.bind(this), 1000);
    } else {
      this.debouncedSearch = this.reloadData.bind(this);
    }

    // ngx-datatable triggers calculations each time mouse enters a row,
    // this will prevent that.
    // this.table.element.addEventListener('mouseenter', (e) => e.stopPropagation());
    this._addTemplates();
    if (!this.sorts) {
      // Check whether the specified identifier exists.
      const exists = _.findIndex(this.localColumns, ['prop', this.identifier]) !== -1;
      // Auto-build the sorting configuration. If the specified identifier doesn't exist,
      // then use the property of the first column.
      this.sorts = this.createSortingDefinition(
        exists ? this.identifier : this.localColumns[0].prop + ''
      );
      // If the specified identifier doesn't exist and it is not forced to use it anyway,
      // then use the property of the first column.
      if (!exists && !this.forceIdentifier) {
        this.identifier = this.localColumns[0].prop + '';
      }
    }

    this.initUserConfig();
    this.localColumns.forEach((c) => {
      if (c.cellTransformation) {
        c.cellTemplate = this.cellTemplates[c.cellTransformation];
      }
      if (!c.flexGrow) {
        c.flexGrow = c.prop + '' === this.identifier ? 1 : 2;
      }
      if (!c.resizeable) {
        c.resizeable = false;
      }
    });

    this.filterHiddenColumns();
    this.initColumnFilters();
    this.updateColumnFilterOptions();

    // Restore route state before the initial reload so server-side tables fire
    // only one API request with the restored search/pagination/filters.
    if (this.preserveStateInRoute && this.router && this.route) {
      this.scrollBasePath = this.getRoutePath(this.router.url);
      this.pendingScrollRestore = this.hasStoredScroll();
      this.restoreStateFromRoute();
    }
    this.routeStateReady = true;

    // Notify all subscribers to reset their current selection.
    this.updateSelection.emit(new CdTableSelection());
    // Load the data table content every N ms or at least once.
    // Force showing the loading indicator if there are subscribers to the fetchData
    // event. This is necessary because it has been set to False in useData() when
    // this method was triggered by ngOnChanges().
    if (this.fetchData.observers.length > 0) {
      this.loadingIndicator = true;
      const loadingSubscription = this.fetchData.subscribe({
        next: () => this.cdRef.detectChanges(),
        complete: () => (this.loadingIndicator = false)
      });
      this._subscriptions.add(loadingSubscription);
    }

    if (_.isInteger(this.autoReload) && this.autoReload > 0) {
      this.reloadSubscriber = this.timerService
        .get(() => of(0), this.autoReload)
        .subscribe(() => {
          this.reloadData();
        });
    } else if (!this.autoReload) {
      this.reloadData();
    } else {
      this.useData();
    }
  }
  onRowDetailHover(event: any) {
    event.target
      .closest('tr')
      .previousElementSibling.classList.remove('cds--expandable-row--hover');
    event.target.closest('tr').previousElementSibling.classList.remove('cds--data-table--selected');
  }
  initUserConfig() {
    if (this.autoSave) {
      this.tableName = this._calculateUniqueTableName(this.localColumns);
      this._loadUserConfig();
      this._initUserConfigAutoSave();
    }
    if (this.limit !== TABLE_LIST_LIMIT || !this.userConfig.limit) {
      this.userConfig.limit = this.limit;
    }
    if (!(this.userConfig.offset >= 0)) {
      this.userConfig.offset = this.model.currentPage - 1;
    }
    if (!this.userConfig.search) {
      this.userConfig.search = this.search;
    }
    if (!this.userConfig.sorts) {
      this.userConfig.sorts = this.sorts;
    }
    if (!this.userConfig.columns) {
      this.updateUserColumns();
    } else {
      this.userConfig.columns.forEach((col) => {
        for (let i = 0; i < this.localColumns.length; i++) {
          if (this.localColumns[i].prop === col.prop) {
            this.localColumns[i].isHidden = col.isHidden;
          }
        }
      });
    }
  }

  _calculateUniqueTableName(columns: any[]) {
    const stringToNumber = (s: string) => {
      if (!_.isString(s)) {
        return 0;
      }
      let result = 0;
      for (let i = 0; i < s.length; i++) {
        result += s.charCodeAt(i) * i;
      }
      return result;
    };
    return columns
      .reduce(
        (result, value, index) =>
          (stringToNumber(value.prop) + stringToNumber(value.name)) * (index + 1) + result,
        0
      )
      .toString();
  }

  _loadUserConfig() {
    const loaded = this.localStorage.getItem(this.tableName);
    if (loaded) {
      this.userConfig = JSON.parse(loaded);
    }
  }

  _initUserConfigAutoSave() {
    const source: Observable<any> = new Observable(this._initUserConfigProxy.bind(this));
    this.saveSubscriber = source.subscribe(this._saveUserConfig.bind(this));
  }

  _initUserConfigProxy(observer: Subject<any>) {
    this.userConfig = new Proxy(this.userConfig, {
      set(config, prop: string, value) {
        config[prop] = value;
        observer.next(config);
        return true;
      }
    });
  }

  _saveUserConfig(config: any) {
    this.localStorage.setItem(this.tableName, JSON.stringify(config));
  }
  updateUserColumns() {
    this.userConfig.columns = this.localColumns.map((c) => ({
      prop: c.prop,
      name: c.name,
      isHidden: !!c.isHidden
    }));
  }

  filterHiddenColumns() {
    this.tableColumns = this.localColumns;
  }

  toggleFilterPopover() {
    this.openFilterPopover = !this.openFilterPopover;

    if (this.openFilterPopover) {
      this.stagedCustomFilters = _.cloneDeep(this.customFilters || []);

      if (this.customFilter && this.customFilters.length === 0) {
        this.addCustomFilter();
      }
    }
  }

  addCustomFilter() {
    if (this.stagedCustomFilters.length === 0) this.nextFilterId = 0;
    this.stagedCustomFilters = [
      ...this.stagedCustomFilters,
      { id: this.nextFilterId++, key: '', value: '' }
    ];
  }

  removeCustomFilter(idToRemove: number) {
    this.stagedCustomFilters = this.stagedCustomFilters.filter(
      (filter) => filter.id !== idToRemove
    );

    if (this.stagedCustomFilters.length === 0) {
      this.addCustomFilter();
    }
  }

  initColumnFilters() {
    let filterableColumns = _.filter(this.localColumns, { filterable: true });
    filterableColumns = [...filterableColumns, ...this.extraFilterableColumns];
    this.columnFilters = filterableColumns.map((col: CdTableColumn) => {
      return {
        column: col,
        options: [],
        value: col.filterInitValue
          ? this.createColumnFilterOption(col.filterInitValue, col.pipe)
          : undefined
      };
    });
    this.selectedFilter = _.first(this.columnFilters);
    this.initSelectedColumnFilters();
  }

  private initSelectedColumnFilters() {
    this.columnFilters.forEach((filter) => {
      this.selectedFilters[filter.column.name] = filter.value?.raw;
    });
  }

  private createColumnFilterOption(
    value: any,
    pipe?: PipeTransform
  ): { raw: string; formatted: string } {
    return {
      raw: _.toString(value),
      formatted: pipe ? pipe.transform(value) : _.toString(value)
    };
  }

  updateColumnFilterOptions() {
    // update all possible values in a column
    this.columnFilters.forEach((filter) => {
      let values: any[];

      if (_.isUndefined(filter.column.filterOptions)) {
        // only allow types that can be easily converted into string
        const pre = _.filter(_.map(this.data, filter.column.prop), (v) => {
          return (_.isString(v) && v !== '') || _.isBoolean(v) || _.isFinite(v) || _.isDate(v);
        });
        values = _.sortedUniq(pre.sort());
      } else {
        values = filter.column.filterOptions;
      }

      const options = values.map((v) => this.createColumnFilterOption(v, filter.column.pipe));

      // In case a previous value is not available anymore
      if (filter.value && _.isUndefined(_.find(options, { raw: filter.value.raw }))) {
        filter.value = undefined;
      }

      filter.options = options;
    });
  }

  // saving the filters to a staged variable so they are not applied immediately
  onChangeFilter(selectedValue: string, filter: CdTableColumnFilter) {
    const filterName = filter.column.name;
    const selectedFilter = this.selectedFilters[filterName];
    const newSelectedFilter = selectedFilter === selectedValue ? undefined : selectedValue;

    this.selectedFilters[filterName] = newSelectedFilter;

    const option = filter.options.find(
      (x: CdTableColumnFilterOption) => x.raw === newSelectedFilter
    );
    this.stagedFilters[filterName] = option;
  }

  onSubmitFilter() {
    this.columnFilters.forEach((filter) => {
      const filterName = filter.column.name;

      if (this.stagedFilters.hasOwnProperty(filterName)) {
        filter.value = this.stagedFilters[filterName];
        this.selectedFilter = filter;
        if (filter.value?.raw !== undefined) {
          this.clearedDefaultFilters.delete(filterName);
        } else if (filter.column.filterInitValue != null) {
          this.clearedDefaultFilters.add(filterName);
        }
      }
    });
    this.stagedFilters = {};

    if (this.customFilter) {
      this.customFilters = this.stagedCustomFilters.filter(
        (customFilter: CdTableCustomColumnFilter) =>
          customFilter.key.trim() !== '' && customFilter.value.trim() !== ''
      );
      this.customFilterChange.emit(this.customFilters);
    }

    this.updateFilter();
    this.openFilterPopover = false;
  }

  onRemoveFilter(filter: CdTableActiveColumnFilter) {
    if (filter.isCustom) {
      this.customFilters = (this.customFilters || []).filter(
        (customFilter: CdTableCustomColumnFilter) => customFilter.id !== filter.original.id
      );
      this.stagedCustomFilters = this.stagedCustomFilters.filter(
        (customFilter: CdTableCustomColumnFilter) => customFilter.id !== filter.original.id
      );

      this.customFilterChange.emit(this.customFilters);
      this.updateFilter();
    } else {
      const columnFilter = filter.original as CdTableColumnFilter;
      const filterName = columnFilter.column.name;
      columnFilter.value = undefined;
      this.selectedFilters[filterName] = undefined;
      delete this.stagedFilters[filterName];
      if (columnFilter.column.filterInitValue != null) {
        this.clearedDefaultFilters.add(filterName);
      }
      if (this.selectedFilter?.column.name === filterName) {
        this.selectedFilter = undefined;
      }
      this.updateFilter();
    }
  }

  doColumnFiltering() {
    const appliedFilters: CdTableColumnFiltersChange['filters'] = [];
    let data = _.isArray(this.data) ? [...this.data] : [];
    let dataOut: any[] = [];
    this.columnFilters.forEach((filter) => {
      if (filter.value === undefined) {
        return;
      }
      appliedFilters.push({
        name: filter.column.name,
        prop: filter.column.prop,
        value: filter.value
      });
      // Separate data to filtered and filtered-out parts.
      const parts = _.partition(data, (row) => {
        const value = _.get(row, filter.column.prop);
        if (_.isUndefined(filter.column.filterPredicate)) {
          // By default, test string equal
          return `${value}` === filter.value.raw;
        } else {
          // Use custom function to filter
          return filter.column.filterPredicate(row, filter.value.raw);
        }
      });
      data = parts[0];
      dataOut = [...dataOut, ...parts[1]];
    });

    if (this.customFilter && this.customFilters.length > 0) {
      this.customFilters.forEach((customFilter: CdTableCustomColumnFilter) => {
        const matchingColumn = this.localColumns.find(
          (col: CdTableColumn) =>
            col.name && col.name.toLowerCase() === customFilter.key.trim().toLowerCase()
        );
        const resolvedProp = matchingColumn
          ? (matchingColumn.prop as string)
          : customFilter.key.trim();
        const displayKeyName = matchingColumn ? matchingColumn.name : customFilter.key;

        appliedFilters.push({
          name: displayKeyName,
          prop: typeof this.customFilter === 'string' ? this.customFilter : resolvedProp,
          value: { raw: customFilter.value, formatted: customFilter.value }
        });
      });

      // grouping filters by keys so we can filter the data with all the given filters
      const groupedFilters = _.groupBy(
        this.customFilters,
        (customFilter: CdTableCustomColumnFilter) => customFilter.key.trim().toLowerCase()
      );
      const filterGroups = Object.values(groupedFilters);

      const parts = _.partition(data, (row) => {
        return filterGroups.every((group) => {
          return group.some((customFilter: CdTableCustomColumnFilter) => {
            const matchingColumn = this.localColumns.find(
              (col: CdTableColumn) =>
                col.name && col.name.toLowerCase() === customFilter.key.trim().toLowerCase()
            );

            const filterKey = matchingColumn
              ? (matchingColumn.prop as string)
              : customFilter.key.trim();
            const rawKey = customFilter.key.trim();
            const filterValue = customFilter.value;

            if (_.has(row, filterKey)) {
              if (`${_.get(row, filterKey)}` === filterValue) return true;
            }

            // this is only when the customFilter is for a column that has a
            // key-value pair for its values.
            // eg: tags of objects in s3.
            if (typeof this.customFilter === 'string' && _.has(row, this.customFilter)) {
              const nestedData = _.get(row, this.customFilter);

              // when the data is an array of objects or strings,
              // we need to check each element in the array.
              if (_.isArray(nestedData)) {
                return _.some(nestedData, (key) => {
                  if (_.isObject(key) && _.has(key, rawKey)) {
                    return `${(key as any)[rawKey]}` === filterValue;
                  }
                  if (typeof key === 'string') {
                    return key === `${rawKey}:${filterValue}` || key === `${rawKey}=${filterValue}`;
                  }
                  return false;
                });
              }

              // if object is a simple dict
              if (_.isObject(nestedData) && !_.isArray(nestedData)) {
                if (_.has(nestedData, rawKey)) {
                  if (`${(nestedData as any)[rawKey]}` === filterValue) return true;
                }
              }
            }
            return false;
          });
        });
      });

      data = parts[0];
      dataOut = [...dataOut, ...parts[1]];
    }

    this.columnFiltersChanged.emit({
      filters: appliedFilters,
      data: data,
      dataOut: dataOut
    });

    // Remove the selection if previously-selected rows are filtered out.
    _.forEach(this.selection.selected, (selectedItem) => {
      if (_.find(data, { [this.identifier]: selectedItem[this.identifier] }) === undefined) {
        this.selection = new CdTableSelection();
        this.updateSelection.emit(_.clone(this.selection));
      }
    });
    return data;
  }

  ngOnDestroy() {
    if (this.preserveStateInRoute && this.router) {
      this.saveScrollPosition();
      // Outside _subscriptions: destroy often runs before NavigationEnd, so a
      // take(1) here can still clear scroll when leaving the list (e.g. /pools).
      this.router.events
        .pipe(
          filter((event): event is NavigationEnd => event instanceof NavigationEnd),
          take(1)
        )
        .subscribe((event) => {
          const nextPath = this.getRoutePath(event.urlAfterRedirects);
          if (this.scrollBasePath && !nextPath.startsWith(this.scrollBasePath)) {
            this.clearStoredScroll();
          }
        });
    }
    if (this.reloadSubscriber) {
      this.reloadSubscriber.unsubscribe();
    }
    if (this.saveSubscriber) {
      this.saveSubscriber.unsubscribe();
    }
    this._subscriptions.unsubscribe();
  }

  _addTemplates() {
    this.cellTemplates.bold = this.tableCellBoldTpl;
    this.cellTemplates.checkIcon = this.checkIconTpl;
    this.cellTemplates.sparkline = this.sparklineTpl;
    this.cellTemplates.routerLink = this.routerLinkTpl;
    this.cellTemplates.perSecond = this.perSecondTpl;
    this.cellTemplates.executing = this.executingTpl;
    this.cellTemplates.classAdding = this.classAddingTpl;
    this.cellTemplates.tag = this.tagTpl;
    this.cellTemplates.map = this.mapTpl;
    this.cellTemplates.truncate = this.truncateTpl;
    this.cellTemplates.timeAgo = this.timeAgoTpl;
    this.cellTemplates.path = this.pathTpl;
    this.cellTemplates.tooltip = this.tooltipTpl;
    this.cellTemplates.copy = this.copyTpl;
    this.cellTemplates.editing = this.editingTpl;
    this.cellTemplates.redirect = this.redirectTpl;
  }

  useCustomClass(value: any): string {
    if (!this.customCss) {
      throw new Error('Custom classes are not set!');
    }
    const classes = Object.keys(this.customCss);
    const css = Object.values(this.customCss)
      .map((v, i) => ((_.isFunction(v) && v(value)) || v === value) && classes[i])
      .filter((x) => x)
      .join(' ');
    return _.isEmpty(css) ? undefined : css;
  }

  ngOnChanges(changes: SimpleChanges) {
    if (changes?.data?.currentValue) {
      this.useData();
    }
  }

  setLimit(e: any) {
    const value = Number(e.target.value);
    if (value > 0) {
      if (this.maxLimit && value > this.maxLimit) {
        this.userConfig.limit = this.maxLimit;
        // change input field to maxLimit
        e.srcElement.value = this.maxLimit;
      } else {
        this.userConfig.limit = value;
      }
      this.model.pageLength = this.userConfig.limit;
    }
    if (this.serverSide) {
      this.reloadData();
    }
    this.syncStateToRoute();
  }

  reloadData() {
    if (!this.updating) {
      this.status = new TableStatus();
      const context = new CdTableFetchDataContext(() => {
        // Do we have to display the error panel?
        if (!!context.errorConfig.displayError) {
          this.status = new TableStatus('danger', $localize`Failed to load data.`);
        }
        // Force data table to show no data?
        if (context.errorConfig.resetData) {
          this.data = [];
        }
        // Stop the loading indicator and reset the data table
        // to the correct state.
        this.useData();
      });
      context.visibleColumns = (this.visibleColumns ?? []).map((c) => c.prop);
      context.pageInfo.offset = this.userConfig.offset;
      context.pageInfo.limit = this.userConfig.limit;
      if (this.serverSide) context.search = this.search;
      else context.search = this.userConfig.search;
      if (this.userConfig.sorts?.length) {
        const sort = this.userConfig.sorts[0];
        context.sort = `${sort.dir === 'desc' ? '-' : '+'}${sort.prop}`;
      }
      this.fetchData.emit(context);
      this.updating = true;
    }
  }

  refreshBtn() {
    this.loadingIndicator = true;
    this.reloadData();
  }

  onPageChange(page: number) {
    this.model.currentPage = page;

    this.userConfig.offset = this.model.currentPage - 1;
    this.userConfig.limit = this.model.pageLength;

    if (this.serverSide) {
      this.loadingIndicator = true;
      this.reloadData();
      this.syncStateToRoute();
      return;
    }

    this.doPagination({});
    this.syncStateToRoute();
  }

  doPagination({
    page = this.model.currentPage,
    size = this.model.pageLength,
    filteredData = this.rows
  }): void {
    if (this.serverSide) {
      this._dataset.next(filteredData);
      return;
    }

    if (this.limit === 0) {
      this.model.currentPage = 1;
      this.model.pageLength = filteredData.length || 1;
      this._dataset.next(filteredData);
      return;
    }
    const { start, end } = this.paginate({ page, size, filteredData });

    const paginated = filteredData?.slice?.(start, end);

    this._dataset.next(paginated);
  }

  /**
   * Pagination function
   */
  paginate = _.cond<TPaginationInput, TPaginationOutput>([
    [(x) => x.page <= 1, (x) => ({ start: 0, end: x.size })],
    [(x) => x.page >= x.filteredData.length, (x) => ({ start: 0, end: x.filteredData.length })],
    [
      (x) => x.page >= x.filteredData.length && x.page * x.size > x.filteredData.length,
      (x) => ({ start: 0, end: x.filteredData.length })
    ],
    [
      (x) => x.page * x.size > x.filteredData.length,
      (x) => ({ start: (x.page - 1) * x.size, end: x.filteredData.length })
    ],
    [_.stubTrue, (x) => ({ start: (x.page - 1) * x.size, end: x.page * x.size })]
  ]);

  rowIdentity() {
    return (row: any) => {
      const id = row[this.identifier];
      if (_.isUndefined(id)) {
        throw new Error(`Wrong identifier "${this.identifier}" -> "${id}"`);
      }
      return id;
    };
  }

  useData() {
    if (!this.data) {
      return; // Wait for data
    }
    this.updateColumnFilterOptions();
    if (this.preserveStateInRoute && !this.serverSide) {
      this.applyClientRoutePagination();
    }
    this.updateFilter();
    if (this.preserveStateInRoute && !this.serverSide) {
      this.clampCurrentPage();
    }
    this.reset();
    this.doSorting();
    if (this.preserveStateInRoute && !this.serverSide) {
      this.clampCurrentPage();
    }
    this.updateSelected();
    this.updateExpanded();
    this.toggleExpandRow();
    if (this.preserveStateInRoute && this.pendingScrollRestore) {
      this.restoreScrollPosition();
    }
  }

  /**
   * Reset the data table to correct state. This includes:
   * - Disable loading indicator
   * - Reset 'Updating' flag
   */
  reset() {
    this.loadingIndicator = false;
    this.updating = false;
  }

  /**
   * After updating the data, we have to update the selected items
   * because details may have changed,
   * or some selected items may have been removed.
   */
  updateSelected() {
    // In server-side mode, if data is empty or not yet loaded, preserve existing selection
    // This prevents clearing selection during page transitions when data is being fetched
    if (this.serverSide && (!this.data || this.data.length === 0)) {
      return;
    }

    const itemsFoundOnCurrentPage = new Set();
    const itemsFromOtherPages = new Set();

    this.selection.selected.forEach((selectedItem) => {
      let foundOnCurrentPage = false;
      for (const row of this.data) {
        if (selectedItem[this.identifier] === row[this.identifier]) {
          itemsFoundOnCurrentPage.add(row);
          foundOnCurrentPage = true;
          break;
        }
      }
      // For server-side pagination, preserve items not on current page
      if (!foundOnCurrentPage && this.serverSide) {
        itemsFromOtherPages.add(selectedItem);
      }
    });

    const selectedItemsOnCurrentPage = Array.from(itemsFoundOnCurrentPage.values());
    const selectedItemsOnOtherPages = Array.from(itemsFromOtherPages.values());

    // For server-side pagination, if no items found on current page but we have
    // items from other pages, preserve them
    if (
      selectedItemsOnCurrentPage.length === 0 &&
      selectedItemsOnOtherPages.length > 0 &&
      this.serverSide
    ) {
      // No items on current page are selected, but we have selections from other pages
      // Keep the selection with items from other pages
      this.selection.selected = selectedItemsOnOtherPages;
      if (this.updateSelectionOnRefresh !== 'never') {
        this.updateSelection.emit(_.clone(this.selection));
      }
      return;
    }

    if (selectedItemsOnCurrentPage.length === 0) {
      this.selection.selected = [];
      this.updateSelection.emit(_.clone(this.selection));
      return;
    }

    selectedItemsOnCurrentPage.forEach((selectedItem: any) => {
      const rowIndex = this.model.data.findIndex(
        (row: TableItem[]) =>
          _.get(row, [0, 'selected', this.identifier]) === selectedItem[this.identifier]
      );
      if (rowIndex > -1) {
        this.model.selectRow(rowIndex, true);
      }
    });

    // For server-side pagination, combine found items with items from other pages
    const finalSelection = this.serverSide
      ? [...selectedItemsOnCurrentPage, ...selectedItemsOnOtherPages]
      : selectedItemsOnCurrentPage;

    if (
      this.updateSelectionOnRefresh === 'onChange' &&
      _.isEqual(this.selection.selected, finalSelection)
    ) {
      return;
    }

    this.selection.selected = finalSelection;

    if (this.updateSelectionOnRefresh !== 'never') {
      this.updateSelection.emit(_.clone(this.selection));
    }
  }

  updateExpanded() {
    if (_.isUndefined(this.expanded) || this.updateExpandedOnRefresh === 'never') {
      return;
    }

    const expandedId = this.expanded[this.identifier];
    const newExpanded = _.find(this.data, (row) => expandedId === row[this.identifier]);

    if (this.updateExpandedOnRefresh === 'onChange' && _.isEqual(this.expanded, newExpanded)) {
      return;
    }

    this.expanded = newExpanded;
  }

  _toggleSelection(rowIndex: number, isSelected: boolean) {
    const selectedData = _.get(this.model.data?.[rowIndex], [0, 'selected']);
    if (isSelected) {
      const alreadySelected = this.selection.selected.some(
        (s) => s[this.identifier] === selectedData[this.identifier]
      );
      if (!alreadySelected) {
        this.selection.selected = [...this.selection.selected, selectedData];
      }
    } else {
      this.selection.selected = this.selection.selected.filter(
        (s) => s[this.identifier] !== selectedData[this.identifier]
      );
    }
  }

  onSelect(selectedRowIndex: number) {
    if (this.selectionType === 'single' || this.selectionType === 'singleRadio') {
      this.model.selectAll(false);
      this.selection.selected = [_.get(this.model.data?.[selectedRowIndex], [0, 'selected'])];
      this.model.selectRow(selectedRowIndex, true);
    } else {
      const isSelected = this.model.rowsSelected[selectedRowIndex] ?? false;
      this._toggleSelection(selectedRowIndex, !isSelected);
      this.model.selectRow(selectedRowIndex, !isSelected);
    }
    this.updateSelection.emit(this.selection);
  }

  onSelectAll() {
    this.model.selectAll(!this.selectAllCheckbox && !this.selectAllCheckboxSomeSelected);
    this.model.rowsSelected.forEach((isSelected: boolean, rowIndex: number) =>
      this._toggleSelection(rowIndex, isSelected)
    );
    this.updateSelection.emit(this.selection);
    this.cdRef.detectChanges();
  }

  onDeselect(deselectedRowIndex: number) {
    this.model.selectRow(deselectedRowIndex, false);
    if (this.selectionType === 'single' || this.selectionType === 'singleRadio') {
      return;
    }
    this._toggleSelection(deselectedRowIndex, false);
    this.updateSelection.emit(this.selection);
  }

  onDeselectAll() {
    this.model.selectAll(false);
    this.model.rowsSelected.forEach((isSelected: boolean, rowIndex: number) =>
      this._toggleSelection(rowIndex, isSelected)
    );
    this.updateSelection.emit(this.selection);
  }

  onBatchActionsCancel() {
    this.model.selectAll(false);
    this.model.rowsSelected.forEach((_isSelected: boolean, rowIndex: number) =>
      this._toggleSelection(rowIndex, false)
    );
  }

  toggleColumn(column: CdTableColumn) {
    const prop: string | number = column.prop;
    const hide = !column.isHidden;
    if (hide && this.visibleColumns.length === 1) {
      column.isHidden = true;
      return;
    }
    _.find(this.localColumns, (c: CdTableColumn) => c.prop === prop).isHidden = hide;
    this.updateColumns();
    this.columnVisibilityChange.emit(column);
  }

  updateColumns() {
    this.updateUserColumns();
    this.filterHiddenColumns();
    const sortProp = this.userConfig.sorts[0].prop;
    if (!_.find(this.visibleColumns, (c: CdTableColumn) => c.prop === sortProp)) {
      this.userConfig.sorts = this.createSortingDefinition(this.visibleColumns[0].prop);
    }
    if (this.showInlineActions && this.tableActions?.dropDownActions?.length) {
      this.tableColumns = [
        ...this.tableColumns,
        {
          name: '',
          prop: '',
          className: 'w25',
          sortable: false,
          cellTemplate: this.tableActionTpl
        }
      ];
    }
    this.cdRef.detectChanges();
  }

  createSortingDefinition(prop: string | number): CdSortPropDir[] {
    return [
      {
        prop: prop,
        dir: CdSortDirection.asc
      }
    ];
  }

  changeSorting(columnIndex: number) {
    if (!this.model?.header?.[columnIndex]) {
      return;
    }

    const prop = this.tableColumns?.[columnIndex]?.prop;

    if (this.model.header[columnIndex].sorted) {
      this.model.header[columnIndex].descending = this.model.header[columnIndex].ascending;
    } else {
      const configDir = this.userConfig?.sorts?.find?.((x) => x.prop === prop)?.dir;
      this.model.header[columnIndex].ascending = configDir === 'asc';
      this.model.header[columnIndex].descending = configDir === 'desc';
    }

    const dir = this.model.header[columnIndex].ascending
      ? CdSortDirection.asc
      : CdSortDirection.desc;
    const sorts = [{ dir, prop }];

    this.userConfig.sorts = sorts;
    if (this.serverSide) {
      this.userConfig.offset = 0;
      this.loadingIndicator = true;
      this.debouncedSearch();
    }

    this.doSorting(columnIndex);
  }

  doSorting(columnIndex?: number) {
    const index =
      columnIndex ||
      this.visibleColumns?.findIndex?.((x) => x.prop === this.userConfig?.sorts?.[0]?.prop);

    if (_.isNil(index) || index < 0 || !this.model?.header?.[index]) {
      return;
    }

    const prop = this.tableColumns?.[index]?.prop;

    const configDir = this.userConfig?.sorts?.find?.((x) => x.prop === prop)?.dir;
    this.model.header[index].ascending = configDir === 'asc';
    this.model.header[index].descending = configDir === 'desc';

    const tmp = this.rows.slice();

    tmp.sort((a, b) => {
      const rowA = _.get(a, prop);
      const rowB = _.get(b, prop);
      if (rowA > rowB) {
        return this.model.header[index].descending ? -1 : 1;
      }
      if (rowB > rowA) {
        return this.model.header[index].descending ? 1 : -1;
      }
      return 0;
    });

    this.model.header[index].sorted = true;
    this.rows = tmp.slice();
  }

  onClearSearch() {
    this.search = '';
    this.expanded = undefined;
    this.updateFilter();
  }

  onClearFilters() {
    this.columnFilters.forEach((filter) => {
      filter.value = undefined;
      if (filter.column.filterInitValue != null) {
        this.clearedDefaultFilters.add(filter.column.name);
      }
    });
    this.selectedFilter = _.first(this.columnFilters);
    this.customFilters = [];
    this.stagedCustomFilters = [];

    if (this.customFilter) {
      this.addCustomFilter();
      this.customFilterChange.emit(this.customFilters);
    }

    this.updateFilter();
    this.initSelectedColumnFilters();
  }

  updateFilter(searchValue?: string) {
    if (typeof searchValue === 'string') {
      this.search = searchValue;
    }
    if (this.serverSide) {
      if (this.userConfig.search !== this.search) {
        // if we don't go back to the first page it will try load
        // a page which could not exists with an especific search
        this.userConfig.offset = 0;
        this.userConfig.limit = this.limit;
        this.userConfig.search = this.search;
        this.updating = false;
        this.debouncedSearch();
      }
      this.rows = this.data;
    } else {
      let rows = this.doColumnFiltering();

      if (this.search.length > 0 && rows?.length) {
        const columns = this.localColumns.filter(
          (c) => c.cellTransformation !== CellTemplate.sparkline
        );
        // update the rows
        rows = this.subSearch(rows, TableComponent.prepareSearch(this.search), columns);
      }

      this.rows = rows;
      if (this.preserveStateInRoute) {
        this.clampCurrentPage();
      }
    }
    this.syncStateToRoute();
  }

  subSearch(data: any[], currentSearch: string[], columns: CdTableColumn[]): any[] {
    if (currentSearch.length === 0 || data.length === 0) {
      return data;
    }
    const searchTerms: string[] = currentSearch.pop().replace(/\+/g, ' ').split(':');
    const columnsClone = [...columns];
    if (searchTerms.length === 2) {
      columns = columnsClone.filter((c) => c.name.toLowerCase().indexOf(searchTerms[0]) !== -1);
    }
    data = this.basicDataSearch(_.last(searchTerms), data, columns);
    // Checks if user searches for column but he is still typing
    return this.subSearch(data, currentSearch, columnsClone);
  }

  basicDataSearch(searchTerm: string, rows: any[], columns: CdTableColumn[]) {
    if (searchTerm.length === 0) {
      return rows;
    }
    return rows.filter((row) => {
      return (
        columns.filter((col) => {
          let cellValue: any = _.get(row, col.prop);

          if (!_.isUndefined(col.pipe)) {
            cellValue = col.pipe.transform(cellValue);
          }
          if (_.isUndefined(cellValue) || _.isNull(cellValue)) {
            return false;
          }

          cellValue = this.toSearchableCellValue(col, cellValue);
          if (_.isUndefined(cellValue) || _.isNull(cellValue)) {
            return false;
          }

          return cellValue.toLowerCase().indexOf(searchTerm) !== -1;
        }).length > 0
      );
    });
  }

  /**
   * Convert a cell value into a searchable string. Columns that display values
   * differently from the raw data can provide `searchFormatter`.
   */
  private toSearchableCellValue(col: CdTableColumn, cellValue: any): string | null {
    if (col.searchFormatter) {
      return col.searchFormatter(cellValue);
    }

    if (_.isArray(cellValue)) {
      cellValue = cellValue.join(' ');
    } else if (_.isNumber(cellValue) || _.isBoolean(cellValue)) {
      cellValue = cellValue.toString();
    }

    if (_.isObjectLike(cellValue)) {
      if (this.searchableObjects) {
        return JSON.stringify(cellValue);
      }
      return null;
    }

    return cellValue;
  }

  getRowClass() {
    // Return the function used to populate a row's CSS classes.
    return () => {
      return {
        clickable: !_.isUndefined(this.selectionType)
      };
    };
  }

  toggleExpandRow() {
    if (_.isNil(this.expanded)) {
      return;
    }

    const expandedRowIndex = this.model.data.findIndex((row: TableItem[]) => {
      const rowSelectedId = _.get(row, [0, 'selected', this.identifier]);
      const expandedId = this.expanded?.[this.identifier];
      return _.isEqual(rowSelectedId, expandedId);
    });

    if (expandedRowIndex < 0) {
      return;
    }

    this.model.rowsExpanded = this.model.rowsExpanded.map(
      (_, rowIndex: number) => rowIndex === expandedRowIndex
    );
  }

  firstExpandedDataInRow(row: TableItem[]) {
    const found = row.find((d) => d.expandedData);
    if (found) {
      return found.expandedData;
    }
    return found;
  }

  shouldExpandAsTable(row: TableItem[]) {
    return row.some((d) => d.expandAsTable);
  }

  isRowExpandable(index: number) {
    return this.model.data[index].some((d) => d && d.expandedData);
  }

  trackByFn(id: string, _index: number, row: TableItem[]) {
    const uniqueIdentifier = _.get(row, [0, 'data', 'row', id])?.toString?.();
    return uniqueIdentifier || row;
  }

  updateSelectAllCheckbox() {
    const selectedRowsCount = this.model.selectedRowsCount();

    if (selectedRowsCount <= 0) {
      // reset select all checkbox if nothing selected
      this.selectAllCheckbox = false;
      this.selectAllCheckboxSomeSelected = false;
    } else if (selectedRowsCount < this.model.data.length) {
      this.selectAllCheckbox = true;
      this.selectAllCheckboxSomeSelected = true;
    } else {
      this.selectAllCheckbox = true;
      this.selectAllCheckboxSomeSelected = false;
    }
  }

  editCellItem(rowId: string, column: CdTableColumn, value: string) {
    const key = `${rowId}-${column.prop}`;
    this.formGroup.addControl(
      key,
      new FormControl('', {
        validators: column.customTemplateConfig?.validators || [],
        asyncValidators: column.customTemplateConfig?.asyncValidators || []
      })
    );
    this.editingCells.add(key);
    if (!this.editStates[rowId]) {
      this.editStates[rowId] = {};
    }
    this.formGroup?.get(key).setValue(value);
    this.editStates[rowId][column.prop] = value;
    this.isCellEditingEvent.emit(true);
  }

  saveCellItem(row: any, colProp: string) {
    const key = `${row[this.identifier]}-${colProp}`;
    const control = this.formGroup.get(key);

    if (control?.invalid) {
      control.setErrors({ cdSubmitButton: true, ...control.errors });
      return;
    }

    this.editSubmitAction.emit({
      state: this.editStates[row[this.identifier]],
      row: row
    });
    this.editingCells.delete(key);
    delete this.editStates[row[this.identifier]][colProp];
  }

  isCellEditing(rowId: string, colProp: string): boolean {
    return this.editingCells.has(`${rowId}-${colProp}`);
  }

  valueChange(rowId: string, colProp: string, value: string) {
    this.editStates[rowId][colProp] = value;
  }

  cancelCellEdit(rowId: string, colProp: string, event?: Event) {
    if (event) {
      event.preventDefault();
      event.stopPropagation();
    }
    const key = `${rowId}-${colProp}`;
    if (!this.formGroup.controls[key]) {
      return;
    }

    if (this.editStates[rowId]) {
      delete this.editStates[rowId][colProp];
    }
    this.editingCells.clear();
    this.isCellEditingEvent.emit(false);

    setTimeout(() => {
      if (this.formGroup.controls[key]) {
        this.formGroup.removeControl(key);
      }
    }, 0);
  }

  /**
   * Read table state from the current route's query params.
   * For server-side tables this runs before the initial reloadData().
   */
  private restoreStateFromRoute(): void {
    const params = this.route?.snapshot?.queryParams;
    if (!params || !Object.keys(params).length) {
      return;
    }

    if (typeof params.search === 'string') {
      this.search = params.search;
      this.userConfig.search = params.search;
    }

    this.restoreFiltersFromRoute(params);
    this.restoreCustomFiltersFromRoute(params);

    // limit === 0 means unlimited rows; still apply it when explicitly present.
    if (params.limit !== undefined && params.limit !== null && params.limit !== '') {
      const parsedLimit = Number(params.limit);
      if (Number.isFinite(parsedLimit) && parsedLimit >= 0 && Number.isInteger(parsedLimit)) {
        this.applyRestoredLimit(parsedLimit);
      }
    }

    const page = this.parsePositiveInt(params.page);
    if (page != null) {
      if (this.serverSide) {
        this.model.currentPage = page;
        this.userConfig.offset = page - 1;
      } else {
        this.pendingRoutePage = page;
      }
    }
  }

  private applyRestoredLimit(limit: number): void {
    this.limit = limit;
    this.userConfig.limit = limit;
    if (limit !== 0) {
      this.model.pageLength = limit;
    }
  }

  private applyClientRoutePagination(): void {
    if (this.pendingRoutePage == null) {
      return;
    }
    if (this.limit === 0) {
      this.model.currentPage = 1;
      return;
    }
    this.model.currentPage = this.pendingRoutePage;
    this.userConfig.offset = this.pendingRoutePage - 1;
  }

  private clampCurrentPage(): void {
    if (this.serverSide || this.limit === 0 || !this.model.pageLength) {
      this.pendingRoutePage = null;
      return;
    }
    const pageSize = this.model.pageLength;
    const maxPage = Math.max(1, Math.ceil((this.rows?.length || 0) / pageSize));
    const desired = this.pendingRoutePage != null ? this.pendingRoutePage : this.model.currentPage;
    const clamped = Math.min(Math.max(1, desired), maxPage);
    this.pendingRoutePage = null;
    if (this.model.currentPage !== clamped) {
      this.model.currentPage = clamped;
      this.userConfig.offset = clamped - 1;
      this.doPagination({});
    }
  }

  private getColumnFilterParamKey(filter: CdTableColumnFilter): string {
    const prop = typeof filter.column.prop === 'string' ? filter.column.prop : '';
    if (prop && this.columnFilters.filter((f) => f.column.prop === prop).length === 1) {
      return prop;
    }
    return filter.column.name;
  }

  private getManagedQueryParamKeys(): string[] {
    return [
      'search',
      'page',
      'limit',
      'customFilters',
      ...this.columnFilters.map((filter) => this.getColumnFilterParamKey(filter))
    ];
  }

  private restoreFiltersFromRoute(params: Params): void {
    this.columnFilters.forEach((filter) => {
      const name = filter.column.name;
      const paramKey = this.getColumnFilterParamKey(filter);
      const hasParamKey = Object.prototype.hasOwnProperty.call(params, paramKey);
      const hasNameKey = Object.prototype.hasOwnProperty.call(params, name);
      if (!hasParamKey && !hasNameKey) {
        return;
      }
      const value = hasParamKey ? params[paramKey] : params[name];
      if (value === null || value === undefined || value === '' || value === 'none') {
        filter.value = undefined;
        this.selectedFilters[name] = undefined;
        if (filter.column.filterInitValue != null) {
          this.clearedDefaultFilters.add(name);
        }
      } else {
        const option =
          filter.options.find((opt) => opt.raw === String(value)) ||
          this.createColumnFilterOption(value, filter.column.pipe);
        filter.value = option;
        this.selectedFilters[name] = option.raw;
        this.clearedDefaultFilters.delete(name);
      }
    });
  }

  private restoreCustomFiltersFromRoute(params: Params): void {
    const raw = params.customFilters;
    if (typeof raw !== 'string' || !raw) {
      return;
    }
    const items = this.parseCustomFilterPairs(raw);
    if (!items) {
      return;
    }
    this.customFilters = items.map((item, index) => ({
      id: index,
      key: item.key,
      value: item.value
    }));
    this.nextFilterId = this.customFilters.length;
    this.stagedCustomFilters = _.cloneDeep(this.customFilters);
  }

  private syncStateToRoute(): void {
    if (
      !this.preserveStateInRoute ||
      !this.routeStateReady ||
      !this.router ||
      !this.route?.snapshot
    ) {
      return;
    }

    const queryParams: Params = {
      search: this.search ? this.search : null,
      customFilters: this.serializeCustomFilters()
    };

    this.columnFilters.forEach((filter) => {
      const name = filter.column.name;
      const paramKey = this.getColumnFilterParamKey(filter);
      if (filter.value?.raw !== undefined && filter.value?.raw !== null) {
        queryParams[paramKey] = filter.value.raw;
      } else if (this.clearedDefaultFilters.has(name)) {
        queryParams[paramKey] = 'none';
      } else {
        queryParams[paramKey] = null;
      }
    });

    if (this.limit === 0 || this.model.pageLength === 0) {
      queryParams.page = null;
      queryParams.limit = this.limit === 0 ? 0 : this.model.pageLength === 0 ? 0 : null;
    } else {
      const page = this.model.currentPage || 1;
      queryParams.page = page > 1 ? page : null;
      queryParams.limit =
        this.model.pageLength && this.model.pageLength !== TABLE_LIST_LIMIT
          ? this.model.pageLength
          : null;
    }

    const current = this.route.snapshot.queryParams;
    const managedKeys = this.getManagedQueryParamKeys();
    const changed = managedKeys.some((key) => {
      const next = queryParams[key] == null ? undefined : String(queryParams[key]);
      const prev = current[key] == null ? undefined : String(current[key]);
      return next !== prev;
    });
    if (!changed) {
      return;
    }

    this.router.navigate([], {
      relativeTo: this.route,
      queryParams,
      queryParamsHandling: 'merge',
      replaceUrl: true
    });
  }

  private serializeCustomFilters(): string | null {
    if (!this.customFilters?.length) {
      return null;
    }
    return this.customFilters
      .map((filter) => `${encodeURIComponent(filter.key)}:${encodeURIComponent(filter.value)}`)
      .join(',');
  }

  private parseCustomFilterPairs(raw: string): Array<{ key: string; value: string }> | null {
    if (raw.startsWith('[')) {
      try {
        const parsed = JSON.parse(raw);
        if (!Array.isArray(parsed)) {
          return null;
        }
        return parsed.filter(
          (item) => item && typeof item.key === 'string' && typeof item.value === 'string'
        );
      } catch {
        return null;
      }
    }
    return raw
      .split(',')
      .map((entry) => {
        const sep = entry.indexOf(':');
        if (sep <= 0) {
          return null;
        }
        return {
          key: decodeURIComponent(entry.slice(0, sep)),
          value: decodeURIComponent(entry.slice(sep + 1))
        };
      })
      .filter((item): item is { key: string; value: string } => item !== null);
  }

  private parsePositiveInt(value: unknown): number | null {
    if (value === undefined || value === null || value === '') {
      return null;
    }
    const parsed = Number(value);
    if (!Number.isFinite(parsed) || parsed < 1 || !Number.isInteger(parsed)) {
      return null;
    }
    return parsed;
  }

  private getRoutePath(url: string): string {
    return (url || '').split('?')[0].split(';')[0] || '/';
  }

  private getScrollStorageKey(): string | null {
    if (!this.scrollBasePath) {
      return null;
    }
    return `${TABLE_SCROLL_STORAGE_PREFIX}${this.scrollBasePath}`;
  }

  private hasStoredScroll(): boolean {
    const key = this.getScrollStorageKey();
    if (!key) {
      return false;
    }
    return sessionStorage.getItem(key) != null;
  }

  private saveScrollPosition(): void {
    const key = this.getScrollStorageKey();
    if (!key) {
      return;
    }
    const container = this.getScrollContainer();
    const scrollY = container?.scrollTop ?? window.scrollY ?? 0;
    sessionStorage.setItem(key, String(scrollY));
  }

  private restoreScrollPosition(): void {
    const key = this.getScrollStorageKey();
    if (!key) {
      this.pendingScrollRestore = false;
      return;
    }
    const raw = sessionStorage.getItem(key);
    this.pendingScrollRestore = false;
    if (raw == null) {
      return;
    }
    const scrollY = Number(raw);
    this.clearStoredScroll();
    if (!Number.isFinite(scrollY)) {
      return;
    }

    this.cdRef.detectChanges();
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        const container = this.getScrollContainer();
        if (container) {
          container.scrollTop = scrollY;
        } else {
          window.scrollTo(0, scrollY);
        }
      });
    });
  }

  private clearStoredScroll(): void {
    const key = this.getScrollStorageKey();
    if (key) {
      sessionStorage.removeItem(key);
    }
  }

  private getScrollContainer(): HTMLElement | null {
    let parent = this.elementRef.nativeElement.parentElement;
    while (parent) {
      const overflowY = getComputedStyle(parent).overflowY;
      if (
        (overflowY === 'auto' || overflowY === 'scroll') &&
        parent.scrollHeight > parent.clientHeight
      ) {
        return parent;
      }
      parent = parent.parentElement;
    }
    return null;
  }
}
