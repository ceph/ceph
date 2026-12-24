import { ComponentFixture, TestBed } from '@angular/core/testing';
import { FormsModule, ReactiveFormsModule } from '@angular/forms';
import { By } from '@angular/platform-browser';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { ActivatedRoute, Router } from '@angular/router';
import { RouterTestingModule } from '@angular/router/testing';

import { NgbDropdownModule, NgbTooltipModule } from '@ng-bootstrap/ng-bootstrap';
import _ from 'lodash';

import { ComponentsModule } from '~/app/shared/components/components.module';
import { TableStatus } from '~/app/shared/classes/table-status';
import { CellTemplate } from '~/app/shared/enum/cell-template.enum';
import { CdTableColumnFilter } from '~/app/shared/models/cd-table-column-filter';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { PipesModule } from '~/app/shared/pipes/pipes.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { TablePaginationComponent } from '../table-pagination/table-pagination.component';
import { TableComponent } from './table.component';
import { ButtonModule, TableModule } from 'carbon-components-angular';
import { NO_ERRORS_SCHEMA } from '@angular/core';

describe('TableComponent', () => {
  let component: TableComponent;
  let fixture: ComponentFixture<TableComponent>;

  const createFakeData = (n: number) => {
    const data = [];
    for (let i = 0; i < n; i++) {
      data.push({
        a: i,
        b: i * 10,
        c: !!(i % 2)
      });
    }
    return data;
  };

  // Minimal accessible name computation: aria-labelledby, then aria-label, then text content.
  const getAccessibleName = (element: HTMLElement): string => {
    const labelledBy = element.getAttribute('aria-labelledby');
    if (labelledBy) {
      return labelledBy
        .split(' ')
        .map((id) => document.getElementById(id)?.textContent ?? '')
        .join(' ')
        .trim();
    }
    return (element.getAttribute('aria-label') ?? element.textContent ?? '').trim();
  };

  const clearLocalStorage = () => {
    component.localStorage.clear();
  };

  configureTestBed({
    declarations: [TableComponent, TablePaginationComponent],
    imports: [
      BrowserAnimationsModule,
      FormsModule,
      ReactiveFormsModule,
      ComponentsModule,
      RouterTestingModule,
      NgbDropdownModule,
      PipesModule,
      TableModule,
      ButtonModule,
      NgbTooltipModule
    ],
    schemas: [NO_ERRORS_SCHEMA]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(TableComponent);
    component = fixture.componentInstance;

    component.data = createFakeData(10);
    component.localColumns = component.columns = [
      { prop: 'a', name: 'Index', filterable: true },
      { prop: 'b', name: 'Index times ten' },
      { prop: 'c', name: 'Odd?', filterable: true }
    ];
    component.ngAfterViewInit();
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should force an identifier', () => {
    component.identifier = 'x';
    component.forceIdentifier = true;
    component.ngOnInit();
    expect(component.identifier).toBe('x');
    expect(component.sorts[0].prop).toBe('a');
    expect(component.sorts).toEqual(component.createSortingDefinition('a'));
  });

  it('should have rows', () => {
    component.useData();
    expect(component.data.length).toBe(10);
    expect(component.rows.length).toBe(component.data.length);
  });

  it('should have an int in setLimit parsing a string', () => {
    expect(component.limit).toBe(10);
    expect(component.limit).toEqual(jasmine.any(Number));

    const e = { target: { value: '1' } };
    component.setLimit(e);
    expect(component.userConfig.limit).toBe(1);
    expect(component.userConfig.limit).toEqual(jasmine.any(Number));
    e.target.value = '-20';
    component.setLimit(e);
    expect(component.userConfig.limit).toBe(1);
  });

  it('should call updateSelection on init', () => {
    component.updateSelection.subscribe((selection: CdTableSelection) => {
      expect(selection.hasSelection).toBeFalsy();
      expect(selection.hasSingleSelection).toBeFalsy();
      expect(selection.hasMultiSelection).toBeFalsy();
      expect(selection.selected.length).toBe(0);
    });
    component.ngOnInit();
  });

  describe('test column filtering', () => {
    let filterIndex: CdTableColumnFilter;
    let filterOdd: CdTableColumnFilter;
    let filterCustom: CdTableColumnFilter;

    const expectColumnFilterCreated = (
      filter: CdTableColumnFilter,
      prop: string,
      options: string[],
      value?: { raw: string; formatted: string }
    ) => {
      expect(filter.column.prop).toBe(prop);
      expect(_.map(filter.options, 'raw')).toEqual(options);
      expect(filter.value).toEqual(value);
    };

    const expectColumnFiltered = (
      changes: { filter: CdTableColumnFilter; value?: string }[],
      results: any[],
      search: string = ''
    ) => {
      component.search = search;
      _.forEach(changes, (change) => {
        component.onChangeFilter(change.value || undefined, change.filter);
        component.onSubmitFilter();
      });
      expect(component.rows).toEqual(results);
      component.onClearSearch();
      component.onClearFilters();
    };

    describe('with visible columns', () => {
      beforeEach(() => {
        component.initColumnFilters();
        component.updateColumnFilterOptions();
        filterIndex = component.columnFilters[0];
        filterOdd = component.columnFilters[1];
      });

      it('should have filters initialized', () => {
        expect(component.columnFilters.length).toBe(2);
        expectColumnFilterCreated(
          filterIndex,
          'a',
          _.map(component.data, (row) => _.toString(row.a))
        );
        expectColumnFilterCreated(filterOdd, 'c', ['false', 'true']);
      });

      it('should add filters', () => {
        // single
        expectColumnFiltered([{ filter: filterIndex, value: '1' }], [{ a: 1, b: 10, c: true }]);

        // multiple
        expectColumnFiltered(
          [
            { filter: filterOdd, value: 'false' },
            { filter: filterIndex, value: '2' }
          ],
          [{ a: 2, b: 20, c: false }]
        );

        // Clear should work
        expect(component.rows).toEqual(component.data);
      });

      it('should remove filters', () => {
        // single
        expectColumnFiltered(
          [
            { filter: filterOdd, value: 'true' },
            { filter: filterIndex, value: '1' },
            { filter: filterIndex, value: undefined }
          ],
          [
            { a: 1, b: 10, c: true },
            { a: 3, b: 30, c: true },
            { a: 5, b: 50, c: true },
            { a: 7, b: 70, c: true },
            { a: 9, b: 90, c: true }
          ]
        );

        // multiple
        expectColumnFiltered(
          [
            { filter: filterOdd, value: 'true' },
            { filter: filterIndex, value: '1' },
            { filter: filterIndex, value: undefined },
            { filter: filterOdd, value: undefined }
          ],
          component.data
        );

        // a selected filter should be removed if it's selected again
        expectColumnFiltered(
          [
            { filter: filterOdd, value: 'true' },
            { filter: filterIndex, value: '1' },
            { filter: filterIndex, value: '1' }
          ],
          [
            { a: 1, b: 10, c: true },
            { a: 3, b: 30, c: true },
            { a: 5, b: 50, c: true },
            { a: 7, b: 70, c: true },
            { a: 9, b: 90, c: true }
          ]
        );
      });

      it('should search from filtered rows', () => {
        expectColumnFiltered(
          [{ filter: filterOdd, value: 'true' }],
          [{ a: 9, b: 90, c: true }],
          '9'
        );

        // Clear should work
        expect(component.rows).toEqual(component.data);
      });
    });

    describe('with custom columns', () => {
      beforeEach(() => {
        // create a new additional column in data
        for (let i = 0; i < component.data.length; i++) {
          const row = component.data[i];
          row['d'] = row.a;
        }
        // create a custom column filter
        component.extraFilterableColumns = [
          {
            name: 'd less than 5',
            prop: 'd',
            filterOptions: ['yes', 'no'],
            filterInitValue: 'yes',
            filterPredicate: (row, value) => {
              if (value === 'yes') {
                return row.d < 5;
              } else {
                return row.d >= 5;
              }
            }
          }
        ];
        component.initColumnFilters();
        component.updateColumnFilterOptions();
        filterIndex = component.columnFilters[0];
        filterOdd = component.columnFilters[1];
        filterCustom = component.columnFilters[2];
      });

      it('should have filters initialized', () => {
        expect(component.columnFilters.length).toBe(3);
        expectColumnFilterCreated(filterCustom, 'd', ['yes', 'no'], {
          raw: 'yes',
          formatted: 'yes'
        });
        component.useData();
        expect(component.rows).toEqual(_.slice(component.data, 0, 5));
      });

      it('should remove filters', () => {
        expectColumnFiltered([{ filter: filterCustom, value: 'no' }], _.slice(component.data, 5));
      });
    });
  });

  describe('test custom filtering', () => {
    beforeEach(() => {
      component.customFilter = true;
      component.customFilters = [];
      component.stagedCustomFilters = [];
      spyOn(component.customFilterChange, 'emit');
      spyOn(component, 'updateFilter');
    });

    it('should toggle popover and add an empty rule', () => {
      component.toggleFilterPopover();

      expect(component.openFilterPopover).toBe(true);
      expect(component.stagedCustomFilters.length).toBe(1);
      expect(component.stagedCustomFilters[0]).toEqual({ id: 0, key: '', value: '' });

      // toggling again should close but not add a new rule
      component.toggleFilterPopover();
      expect(component.openFilterPopover).toBe(false);
      expect(component.stagedCustomFilters.length).toBe(1);
    });

    it('should manually add new custom filters', () => {
      component.addCustomFilter();
      component.addCustomFilter();
      expect(component.stagedCustomFilters.length).toBe(2);
      expect(component.stagedCustomFilters[0]).toEqual({ id: 0, key: '', value: '' });
      expect(component.stagedCustomFilters[1]).toEqual({ id: 1, key: '', value: '' });
    });

    it('should remove a filter by its id', () => {
      component.addCustomFilter();
      component.addCustomFilter();
      component.addCustomFilter();

      component.removeCustomFilter(1);
      expect(component.stagedCustomFilters.length).toBe(2);
      expect(component.stagedCustomFilters[0]).toEqual({ id: 0, key: '', value: '' });
      expect(component.stagedCustomFilters[1]).toEqual({ id: 2, key: '', value: '' });
    });

    it('should empty the textboxes when removing last item', () => {
      component.addCustomFilter();
      component.stagedCustomFilters[0] = { id: 0, key: 'foo', value: 'bar' };

      component.removeCustomFilter(0);
      expect(component.stagedCustomFilters[0]).toEqual({ id: 0, key: '', value: '' });
    });

    it('should emit custom filters on submit', () => {
      component.addCustomFilter();
      component.stagedCustomFilters[0] = { id: 0, key: 'foo', value: 'bar' };
      component.onSubmitFilter();
      expect(component.customFilterChange.emit).toHaveBeenCalledWith([
        { id: 0, key: 'foo', value: 'bar' }
      ]);
    });

    it('should emit custom filters on clearing all filters', () => {
      component.addCustomFilter();
      component.stagedCustomFilters[0] = { id: 0, key: 'foo', value: 'bar' };
      component.onClearFilters();
      expect(component.customFilterChange.emit).toHaveBeenCalledWith([]);
    });

    it('should disable the apply button if any of the staged filters are invalid', () => {
      component.addCustomFilter();
      component.stagedCustomFilters[0] = { id: 0, key: 'foo', value: '' };
      expect(component.isApplyFilterDisabled).toBe(true);
    });

    it('should not disable the apply button if all of the staged filters are valid or empty', () => {
      component.addCustomFilter();
      component.stagedCustomFilters[0] = { id: 0, key: 'foo', value: 'bar' };
      expect(component.isApplyFilterDisabled).toBe(false);

      component.removeCustomFilter(0);
      component.addCustomFilter();
      component.stagedCustomFilters[0] = { id: 0, key: '', value: '' };
      expect(component.isApplyFilterDisabled).toBe(false);
    });
  });

  describe('test search', () => {
    const expectSearch = (keyword: string, expectedResult: object[]) => {
      component.search = keyword;
      component.updateFilter();
      component.useData();
      component.ngAfterViewInit();
      fixture.detectChanges();
      expect(component.rows).toEqual(expectedResult);
      component.onClearSearch();
    };

    describe('searchableObjects', () => {
      const testObject = {
        obj: {
          min: 8,
          max: 123
        }
      };

      beforeEach(() => {
        component.data = [testObject];
        component.localColumns = [{ prop: 'obj', name: 'Object' }];
      });

      it('should not search through objects as default case', () => {
        expect(component.searchableObjects).toBe(false);
        expectSearch('8', []);
      });

      it('should search through objects if searchableObjects is set to true', () => {
        component.searchableObjects = true;
        expectSearch('28', []);
        expectSearch('8', [testObject]);
        expectSearch('123', [testObject]);
        expectSearch('max', [testObject]);
      });
    });

    it('should find a particular number', () => {
      expectSearch('5', [{ a: 5, b: 50, c: true }]);
      expectSearch('9', [{ a: 9, b: 90, c: true }]);
    });

    it('should find boolean values', () => {
      expectSearch('true', [
        { a: 1, b: 10, c: true },
        { a: 3, b: 30, c: true },
        { a: 5, b: 50, c: true },
        { a: 7, b: 70, c: true },
        { a: 9, b: 90, c: true }
      ]);
      expectSearch('false', [
        { a: 0, b: 0, c: false },
        { a: 2, b: 20, c: false },
        { a: 4, b: 40, c: false },
        { a: 6, b: 60, c: false },
        { a: 8, b: 80, c: false }
      ]);
    });

    it('should test search keyword preparation', () => {
      const prepare = TableComponent.prepareSearch;
      const expected = ['a', 'b', 'c'];
      expect(prepare('a b c')).toEqual(expected);
      expect(prepare('a,, b,,  c')).toEqual(expected);
      expect(prepare('a,,,, b,,,     c')).toEqual(expected);
      expect(prepare('a+b c')).toEqual(['a+b', 'c']);
      expect(prepare('a,,,+++b,,,     c')).toEqual(['a+++b', 'c']);
      expect(prepare('"a b c"   "d e  f", "g, h i"')).toEqual(['a+b+c', 'd+e++f', 'g+h+i']);
    });

    it('should search for multiple values', () => {
      expectSearch('2 20 false', [{ a: 2, b: 20, c: false }]);
      expectSearch('false 2', [{ a: 2, b: 20, c: false }]);
    });

    it('should filter by column', () => {
      expectSearch('index:5', [{ a: 5, b: 50, c: true }]);
      expectSearch('times:50', [{ a: 5, b: 50, c: true }]);
      expectSearch('times:50 index:5', [{ a: 5, b: 50, c: true }]);
      expectSearch('Odd?:true', [
        { a: 1, b: 10, c: true },
        { a: 3, b: 30, c: true },
        { a: 5, b: 50, c: true },
        { a: 7, b: 70, c: true },
        { a: 9, b: 90, c: true }
      ]);
      component.data = createFakeData(100);
      expectSearch('index:1 odd:true times:110', [{ a: 11, b: 110, c: true }]);
    });

    it('should search through arrays', () => {
      component.localColumns = [
        { prop: 'a', name: 'Index' },
        { prop: 'b', name: 'ArrayColumn' }
      ];

      component.data = [
        { a: 1, b: ['foo', 'bar'] },
        { a: 2, b: ['baz', 'bazinga'] }
      ];
      expectSearch('bar', [{ a: 1, b: ['foo', 'bar'] }]);
      expectSearch('arraycolumn:bar arraycolumn:foo', [{ a: 1, b: ['foo', 'bar'] }]);
      expectSearch('arraycolumn:baz arraycolumn:inga', [{ a: 2, b: ['baz', 'bazinga'] }]);

      component.data = [
        { a: 1, b: [1, 2] },
        { a: 2, b: [3, 4] }
      ];
      expectSearch('arraycolumn:1 arraycolumn:2', [{ a: 1, b: [1, 2] }]);
    });

    it('should search using column searchFormatter', () => {
      component.localColumns = [
        { prop: 'a', name: 'Index' },
        {
          prop: 'b',
          name: 'OSDs',
          searchFormatter: (value: number[]) => value.map((id) => `osd.${id}`).join(' ')
        }
      ];
      component.data = [
        { a: 1, b: [12] },
        { a: 2, b: [34] }
      ];
      expectSearch('osd.12', [{ a: 1, b: [12] }]);
      expectSearch('osd', [
        { a: 1, b: [12] },
        { a: 2, b: [34] }
      ]);
      expectSearch('34', [{ a: 2, b: [34] }]);
    });

    it('should search with spaces', () => {
      const expectedResult = [{ a: 2, b: 20, c: false }];
      expectSearch(`'Index times ten':20`, expectedResult);
      expectSearch('index+times+ten:20', expectedResult);
    });

    it('should filter results although column name is incomplete', () => {
      component.data = createFakeData(3);
      expectSearch(`'Index times ten'`, []);
      expectSearch(`'Ind'`, []);
      expectSearch(`'Ind:'`, [
        { a: 0, b: 0, c: false },
        { a: 1, b: 10, c: true },
        { a: 2, b: 20, c: false }
      ]);
    });

    it('should search if column name is incomplete', () => {
      const expectedData = [
        { a: 0, b: 0, c: false },
        { a: 1, b: 10, c: true },
        { a: 2, b: 20, c: false }
      ];
      component.data = _.clone(expectedData);
      expectSearch('inde', []);
      expectSearch('index:', expectedData);
      expectSearch('index times te', []);
    });

    it('should restore full table after search', () => {
      component.useData();
      expect(component.rows.length).toBe(10);
      component.search = '3';
      component.updateFilter();
      expect(component.rows.length).toBe(1);
      component.onClearSearch();
      expect(component.rows.length).toBe(10);
    });

    it('should work with undefined data', () => {
      component.data = [];
      component.search = '3';
      component.updateFilter();
      expect(component.rows?.length).toBeFalsy();
    });

    it('should show search-specific empty state when a search term has no matches', () => {
      component.searchEmptyStateTitle = 'No matching results';
      component.searchEmptyStateMessage = 'No records match the current search criteria.';
      component.search = 'does-not-exist';
      component.updateFilter();

      expect(component.rows).toEqual([]);
      expect(component.displayedEmptyStateTitle).toBe('No matching results');
      expect(component.displayedEmptyStateMessage).toBe(
        'No records match the current search criteria.'
      );

      component.onClearSearch();
      expect(component.displayedEmptyStateTitle).toBe(component.emptyStateTitle);
      expect(component.displayedEmptyStateMessage).toBe(component.emptyStateMessage);
    });
  });

  describe('after ngInit', () => {
    const toggleColumn = (prop: string, checked: boolean) => {
      component.toggleColumn({
        data: prop,
        prop: prop,
        isHidden: checked
      });
    };

    const equalStorageConfig = () => {
      expect(JSON.stringify(component.userConfig)).toBe(
        component.localStorage.getItem(component.tableName)
      );
    };

    beforeEach(() => {
      component.ngOnInit();
      component.ngAfterViewInit();
      fixture.detectChanges();
    });

    it('should have updated the column definitions', () => {
      expect(component.localColumns[0].flexGrow).toBe(1);
      expect(component.localColumns[1].flexGrow).toBe(2);
      expect(component.localColumns[2].flexGrow).toBe(2);
      expect(component.localColumns[2].resizeable).toBe(false);
    });

    it('should have table columns', () => {
      expect(component.tableColumns.length).toBe(3);
      expect(component.tableColumns).toEqual(component.localColumns);
    });

    it('should have a unique identifier which it searches for', () => {
      expect(component.identifier).toBe('a');
      expect(component.userConfig.sorts[0].prop).toBe('a');
      expect(component.userConfig.sorts).toEqual(component.createSortingDefinition('a'));
      equalStorageConfig();
    });

    it('should remove column "a"', () => {
      const expectedData = [
        { a: 0, b: 0, c: false },
        { a: 1, b: 10, c: true },
        { a: 2, b: 20, c: false }
      ];
      component.data = _.clone(expectedData);
      fixture.detectChanges();

      expect(component.userConfig.sorts[0].prop).toBe('a');
      toggleColumn('a', false);
      expect(component.userConfig.sorts[0].prop).toBe('b');
      expect(component.visibleColumns.length).toBe(2);
      equalStorageConfig();
    });

    it('should not be able to remove all columns', () => {
      expect(component.userConfig.sorts[0].prop).toBe('a');
      toggleColumn('a', false);
      toggleColumn('b', false);
      toggleColumn('c', false);
      expect(component.userConfig.sorts[0].prop).toBe('c');
      expect(component.visibleColumns.length).toBe(1);
      equalStorageConfig();
    });

    it('should enable column "a" again', () => {
      expect(component.userConfig.sorts[0].prop).toBe('a');
      toggleColumn('a', false);
      toggleColumn('a', true);
      expect(component.userConfig.sorts[0].prop).toBe('b');
      expect(component.visibleColumns.length).toBe(3);
      equalStorageConfig();
    });

    it('should toggle on off columns', () => {
      for (const column of component.columns) {
        component.toggleColumn(column);
        expect(column.isHidden).toBeTruthy();
        component.toggleColumn(column);
        expect(column.isHidden).toBeFalsy();
      }
    });

    it('should emit columnVisibilityChange when a column is toggled', () => {
      const emitSpy = jest.spyOn(component.columnVisibilityChange, 'emit');
      const column = component.columns[0];
      component.toggleColumn(column);
      expect(emitSpy).toHaveBeenCalledWith(column);
    });

    it('should pass the visible columns to the fetch data context', () => {
      const fetchSpy = jest.spyOn(component.fetchData, 'emit');
      component.reloadData();
      const context = fetchSpy.mock.calls[0][0] as CdTableFetchDataContext;
      expect(context.visibleColumns).toEqual(component.visibleColumns.map((c) => c.prop));
    });

    afterEach(() => {
      clearLocalStorage();
    });
  });

  describe('test cell transformations', () => {
    interface ExecutingTemplateConfig {
      valueClass?: string;
      executingClass?: string;
    }

    const testExecutingTemplate = (templateConfig?: ExecutingTemplateConfig) => {
      const state = 'updating';
      const value = component.data[0].a;

      component.autoReload = -1;
      component.columns[0].cellTransformation = CellTemplate.executing;
      if (templateConfig) {
        component.columns[0].customTemplateConfig = templateConfig;
      }

      const data = createFakeData(10);
      const firstRow = {
        ...data[0],
        cdExecuting: state,
        customTemplateConfig: templateConfig || undefined
      };
      component.data = [firstRow, data.filter((x) => x.a !== firstRow.a)];
      component.localColumns = component.columns = [
        { prop: 'a', name: 'Index', filterable: true, cellTransformation: CellTemplate.executing },
        { prop: 'b', name: 'Index times ten' },
        { prop: 'c', name: 'Odd?', filterable: true }
      ];
      component.ngOnInit();
      component.ngAfterViewInit();
      fixture.detectChanges();

      const elements = fixture.debugElement
        .query(By.css('[cdstablerow] [cdstabledata]'))
        .queryAll(By.css('span'));
      expect(elements.length).toBe(2);

      // Value
      const valueElement = elements[0];
      if (templateConfig?.valueClass) {
        templateConfig.valueClass.split(' ').forEach((clz) => {
          expect(valueElement.classes).toHaveProperty(clz);
        });
      }
      expect(valueElement.nativeElement.textContent.trim()).toBe(`${value}`);
      // Executing state
      const executingElement = elements[1];
      if (templateConfig?.executingClass) {
        templateConfig.executingClass.split(' ').forEach((clz) => {
          expect(executingElement.classes).toHaveProperty(clz);
        });
      }
      expect(executingElement.nativeElement.textContent.trim()).toBe(`(${state})`);
    };

    it('should pass the latest row to reused cells when only row state changes', () => {
      component.identifier = 'id';
      component.localColumns = component.columns = [{ prop: 'id', name: 'ID' }];
      component.ngOnInit();
      component.ngAfterViewInit();

      component.data = [{ id: 1 }];
      component.useData();
      const updatedRow = { id: 1, cdExecuting: 'deleting' };
      component.data = [updatedRow];
      component.useData();

      expect(component.model.data[0][0].data.row).toBe(updatedRow);
    });

    const testEditingTemplate = (editing = false) => {
      component.autoReload = -1;

      const data = createFakeData(10);
      // add id to every row so that we can use it to save the state.
      component.data = data.map((item, i) => ({
        ...item,
        id: `id-${i}`
      }));
      component.localColumns = component.columns = [
        {
          prop: 'a',
          name: 'Name',
          cellTransformation: CellTemplate.editing,
          customTemplateConfig: {
            validators: []
          }
        }
      ];

      // trigger an editing by setting the edit state.
      if (editing) {
        component.editCellItem('id-0', component.localColumns[0], '0');
      }

      component.identifier = 'id';
      component.ngOnInit();
      component.ngAfterViewInit();
      fixture.detectChanges();

      if (editing) {
        const inputElement = fixture.debugElement
          .query(By.css('[cdstablerow] [cdstabledata]'))
          .query(By.css('input'));
        expect(inputElement).not.toBeNull();

        const saveButton = fixture.debugElement
          .query(By.css('[cdstablerow] [cdstabledata]'))
          .query(By.css('#cell-inline-save-btn'));
        expect(saveButton).not.toBeNull();

        const svgElement = saveButton.nativeElement.querySelector('svg');
        expect(svgElement).not.toBeNull();
        expect(svgElement.classList.contains('check-icon')).toBeTruthy();
      } else {
        const editButton = fixture.debugElement
          .query(By.css('[cdstablerow] [cdstabledata]'))
          .query(By.css('#cell-inline-edit-btn'));
        expect(editButton).not.toBeNull();

        const svgElement = editButton.nativeElement.querySelector('svg');
        expect(svgElement).not.toBeNull();
        expect(svgElement.classList.contains('edit-icon')).toBeTruthy();
      }
    };

    it('should display executing template', () => {
      testExecutingTemplate();
    });

    it('should display executing template with custom classes', () => {
      testExecutingTemplate({ valueClass: 'a b', executingClass: 'c d' });
    });

    it('should display an edit icon on the cell', () => {
      testEditingTemplate();
    });

    it('should display input element and save button if editing', () => {
      testEditingTemplate(true);
    });
  });

  describe('reload data', () => {
    beforeEach(() => {
      component.ngOnInit();
      component.data = [];
      component['updating'] = false;
    });

    it('should call fetchData callback function', () => {
      component.fetchData.subscribe((context: any) => {
        expect(context instanceof CdTableFetchDataContext).toBeTruthy();
      });
      component.reloadData();
    });

    it('should call error function', () => {
      component.data = createFakeData(5);
      component.fetchData.subscribe((context: any) => {
        context.error();
        expect(component.status.type).toBe('danger');
        expect(component.data.length).toBe(0);
        expect(component.loadingIndicator).toBeFalsy();
        expect(component['updating']).toBeFalsy();
      });
      component.reloadData();
    });

    it('should call error function with custom config', () => {
      component.data = createFakeData(10);
      component.fetchData.subscribe((context: any) => {
        context.errorConfig.resetData = false;
        context.errorConfig.displayError = false;
        context.error();
        expect(component.status.type).toBe('danger');
        expect(component.data.length).toBe(10);
        expect(component.loadingIndicator).toBeFalsy();
        expect(component['updating']).toBeFalsy();
      });
      component.reloadData();
    });

    it('should update selection on refresh - "onChange"', () => {
      spyOn(component.updateSelection, 'emit');
      component.data = createFakeData(10);
      component.selection.selected = [_.clone(component.data[1])];
      component.updateSelectionOnRefresh = 'onChange';
      component.updateSelected();
      expect(component.updateSelection.emit).toHaveBeenCalledTimes(0);
      component.data[1].d = !component.data[1].d;
      component.updateSelected();
      expect(component.updateSelection.emit).toHaveBeenCalled();
    });

    it('should update selection on refresh - "always"', () => {
      spyOn(component.updateSelection, 'emit');
      component.data = createFakeData(10);
      component.selection.selected = [_.clone(component.data[1])];
      component.updateSelectionOnRefresh = 'always';
      component.updateSelected();
      expect(component.updateSelection.emit).toHaveBeenCalled();
      component.data[1].d = !component.data[1].d;
      component.updateSelected();
      expect(component.updateSelection.emit).toHaveBeenCalled();
    });

    it('should update selection on refresh - "never"', () => {
      spyOn(component.updateSelection, 'emit');
      component.data = createFakeData(10);
      component.selection.selected = [_.clone(component.data[1])];
      component.updateSelectionOnRefresh = 'never';
      component.updateSelected();
      expect(component.updateSelection.emit).toHaveBeenCalledTimes(0);
      component.data[1].d = !component.data[1].d;
      component.updateSelected();
      expect(component.updateSelection.emit).toHaveBeenCalledTimes(0);
    });

    afterEach(() => {
      clearLocalStorage();
    });
  });

  describe('column toggle button', () => {
    const getColumnToggleButton = () =>
      fixture.debugElement.query(By.css('[data-testid="column-toggle-button"]'));

    it('should show the column toggle button by default', () => {
      expect(component.showColumnToggle).toBe(true);
      expect(getColumnToggleButton()).not.toBeNull();
    });

    it('should hide the column toggle button when showColumnToggle is false', () => {
      fixture.componentRef.setInput('showColumnToggle', false);
      fixture.detectChanges();
      expect(getColumnToggleButton()).toBeNull();
    });

    it('should have an accessible name', () => {
      expect(getAccessibleName(getColumnToggleButton().nativeElement)).toBe('Show or hide columns');
    });
  });

  describe('refresh button', () => {
    const getRefreshButton = () =>
      fixture.debugElement.query(By.css('[data-testid="refresh-button"]'));

    beforeEach(() => {
      component.fetchData.subscribe(() => {});
    });

    it('should be named "Refresh" when the status has no message', () => {
      component.status = new TableStatus();
      fixture.detectChanges();
      expect(getAccessibleName(getRefreshButton().nativeElement.querySelector('button'))).toBe(
        'Refresh'
      );
    });

    it('should be named after the status message when there is one', () => {
      component.status = new TableStatus('danger', 'Failed to load data.');
      fixture.detectChanges();
      expect(getAccessibleName(getRefreshButton().nativeElement.querySelector('button'))).toBe(
        'Failed to load data.'
      );
    });
  });

  describe('table settings button', () => {
    const getTableSettingsButton = () =>
      fixture.debugElement.query(By.css('[data-testid="table-settings-button"]'));

    it('should hide the table settings button by default', () => {
      expect(getTableSettingsButton()).toBeNull();
    });

    it('should show the table settings button when settingsTemplate is provided', () => {
      const mockTemplate = {} as any;
      fixture.componentRef.setInput('settingsTemplate', mockTemplate);
      fixture.detectChanges();
      expect(getTableSettingsButton()).not.toBeNull();
    });

    it('should be a native button so the overflow menu receives the click', () => {
      // cds-icon-button stops click propagation, which would prevent cdsOverflowMenu from opening.
      fixture.componentRef.setInput('settingsTemplate', {} as any);
      fixture.detectChanges();
      expect(getTableSettingsButton().nativeElement.tagName).toBe('BUTTON');
    });
  });

  describe('useCustomClass', () => {
    beforeEach(() => {
      component.customCss = {
        'tag-danger': 'active',
        'secret secret-number': 123.456,
        btn: (v) => _.isString(v) && v.startsWith('http'),
        secure: (v) => _.isString(v) && v.startsWith('https')
      };
    });

    it('should throw an error if custom classes are not set', () => {
      component.customCss = undefined;
      expect(() => component.useCustomClass('active')).toThrow('Custom classes are not set!');
    });

    it('should not return any class', () => {
      ['', 'something', 123, { complex: 1 }, [1, 2, 3]].forEach((value) =>
        expect(component.useCustomClass(value)).toBe(undefined)
      );
    });

    it('should match a string and return the corresponding class', () => {
      expect(component.useCustomClass('active')).toBe('tag-danger');
    });

    it('should match a number and return the corresponding class', () => {
      expect(component.useCustomClass(123.456)).toBe('secret secret-number');
    });

    it('should match against a function and return the corresponding class', () => {
      expect(component.useCustomClass('http://no.ssl')).toBe('btn');
    });

    it('should match against multiple functions and return the corresponding classes', () => {
      expect(component.useCustomClass('https://secure.it')).toBe('btn secure');
    });
  });

  describe('test expand and collapse feature', () => {
    beforeEach(() => {
      spyOn(component.setExpandedRow, 'emit');

      // Setup table
      component.identifier = 'a';
      component.data = createFakeData(10);

      // Select item
      component.expanded = _.clone(component.data[1]);
    });

    describe('update expanded on refresh', () => {
      const updateExpendedOnState = (state: 'always' | 'never' | 'onChange') => {
        component.updateExpandedOnRefresh = state;
        component.updateExpanded();
      };

      beforeEach(() => {
        // Mock change
        component.data[1].b = 'test';
      });

      it('refreshes "always"', () => {
        updateExpendedOnState('always');
        expect(component.expanded.b).toBe('test');
        expect(component.setExpandedRow.emit).toHaveBeenCalled();
      });

      it('refreshes "onChange"', () => {
        updateExpendedOnState('onChange');
        expect(component.expanded.b).toBe('test');
        expect(component.setExpandedRow.emit).toHaveBeenCalled();
      });

      it('does not refresh "onChange" if data is equal', () => {
        component.data[1].b = 10; // Reverts change
        updateExpendedOnState('onChange');
        expect(component.expanded.b).toBe(10);
        // setExpandRow is called to reset the expanded state.
        // Commeting out the line below because this might be reversed on next iteration
        // expect(component.setExpandedRow.emit).not.toHaveBeenCalled();
      });

      it('"never" refreshes', () => {
        updateExpendedOnState('never');
        expect(component.expanded.b).toBe(10);
        // setExpandRow is called to reset the expanded state.
        // Commeting out the line below because this might be reversed on next iteration
        // expect(component.setExpandedRow.emit).not.toHaveBeenCalled();
      });
    });

    it('should open the table details and close other expanded rows', () => {
      component.data = [{ a: 1, b: 10, c: true }];
      component.useData();
      component.ngAfterViewInit();
      fixture.detectChanges();
      component.toggleExpandRow();
      expect(component.expanded).toEqual({ a: 1, b: 10, c: true });
      expect(component.model.rowsExpanded.every((x) => x)).toBeTruthy();
    });

    it('should close the current table details expansion', () => {
      component.useData();
      component.model.rowsExpanded = component.model.rowsIndices.map((_) => false);
      component.model.rowsIndices.forEach((i) => component.model.expandRow(i, false));
      expect(component.expanded).toBeUndefined();
      expect(component.setExpandedRow.emit).toHaveBeenCalledWith(undefined);
      expect(component.model.rowsExpanded.every((x) => x)).toBeFalsy();
    });

    it('should not select the row when the row is expanded', () => {
      expect(component.selection.selected).toEqual([]);
      component.toggleExpandRow();
      expect(component.selection.selected).toEqual([]);
    });

    it('should not change selection when expanding different row', () => {
      component.useData();
      expect(component.selection.selected).toEqual([]);
      expect(component.expanded).toEqual(component.data[1]);
      component.selection.selected = [component.data[2]];
      component.model.rowsExpanded = component.model.rowsIndices.map((i) => i === 3);
      component.model.expandRow(3, true);
      expect(component.selection.selected).toEqual([component.data[2]]);
      expect(component.expanded).toEqual(component.data[3]);
    });
  });

  describe('URL synchronization', () => {
    let router: Router;
    let route: any;

    beforeEach(() => {
      router = TestBed.inject(Router);
      route = TestBed.inject(ActivatedRoute);
      spyOn(router, 'navigate');

      component.columns = [
        { prop: 'a', name: 'Index', filterable: true, filterQueryParam: 'idx' },
        { prop: 'c', name: 'Odd?', filterable: true, filterQueryParam: 'odd' }
      ];
      component.data = createFakeData(10);
    });

    it('should initialize search and column filters from query parameters', () => {
      component.ngOnInit();
      component.applyUrlParams({ idx: '3' });

      const idxFilter = component.columnFilters.find((f) => f.column.name === 'Index');
      expect(idxFilter?.value?.raw).toBe('3');
      expect(component.rows.length).toBe(1);
      expect(component.rows[0].a).toBe(3);
    });

    it('should update URL query parameters when a filter is submitted', () => {
      component.ngOnInit();
      const filter = component.columnFilters.find((f) => f.column.name === 'Index');
      component.onChangeFilter('5', filter);
      component.onSubmitFilter();

      expect(router.navigate).toHaveBeenCalledWith(
        [],
        expect.objectContaining({
          queryParams: expect.objectContaining({ idx: '5' }),
          queryParamsHandling: 'merge',
          replaceUrl: true
        })
      );
    });

    it('should update URL query parameters when a filter is removed', () => {
      route.snapshot.queryParams = { idx: '5' };
      component.ngOnInit();
      const filter = component.columnFilters.find((f) => f.column.name === 'Index');
      filter.value = { raw: '5', formatted: '5' };
      component.onRemoveFilter({
        isCustom: false,
        id: 'std_Index',
        name: 'Index',
        value: '5',
        original: filter
      });

      expect(router.navigate).toHaveBeenCalledWith(
        [],
        expect.objectContaining({
          queryParams: expect.objectContaining({ idx: null }),
          queryParamsHandling: 'merge',
          replaceUrl: true
        })
      );
    });

    it('should clear URL query parameters when all filters are cleared', () => {
      route.snapshot.queryParams = { idx: '5', odd: 'true' };
      component.ngOnInit();
      const filter = component.columnFilters.find((f) => f.column.name === 'Index');
      filter.value = { raw: '5', formatted: '5' };
      component.onClearFilters();

      expect(router.navigate).toHaveBeenCalledWith(
        [],
        expect.objectContaining({
          queryParams: expect.objectContaining({ idx: null, odd: null }),
          queryParamsHandling: 'merge',
          replaceUrl: true
        })
      );
    });

    it('should update URL query parameters when search is cleared', () => {
      route.snapshot.queryParams = { search: 'test' };
      component.ngOnInit();
      component.search = 'test';
      component.onClearSearch();

      expect(router.navigate).toHaveBeenCalledWith(
        [],
        expect.objectContaining({
          queryParams: expect.objectContaining({ search: null }),
          queryParamsHandling: 'merge',
          replaceUrl: true
        })
      );
    });

    it('should not update URL when urlSync is false', () => {
      component.urlSync = false;
      component.ngOnInit();
      const filter = component.columnFilters.find((f) => f.column.name === 'Index');
      component.onChangeFilter('5', filter);
      component.onSubmitFilter();

      expect(router.navigate).not.toHaveBeenCalled();
    });
    it('should not wipe incoming query parameters when data arrives before ngOnInit', () => {
      // ngOnChanges() runs before ngOnInit() and calls updateFilter() with no filters yet.
      component.updateFilter();
      expect(router.navigate).not.toHaveBeenCalled();

      component.ngOnInit();
      component.applyUrlParams({ idx: '3' });
      expect(component.columnFilters.find((f) => f.column.name === 'Index')?.value?.raw).toBe('3');
    });

    it('should filter rows and update totalDataLength in serverSide mode when column filter is applied', () => {
      component.serverSide = true;
      component.count = 10;
      component.ngOnInit();
      component.applyUrlParams({ idx: '3' });

      expect(component.rows.length).toBe(1);
      expect(component.rows[0].a).toBe(3);
      expect(component.model.totalDataLength).toBe(1);
    });
  });
});
