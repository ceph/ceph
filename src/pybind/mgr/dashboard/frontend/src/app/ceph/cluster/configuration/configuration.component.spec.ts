import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { FormsModule } from '@angular/forms';
import { By } from '@angular/platform-browser';
import { BrowserAnimationsModule } from '@angular/platform-browser/animations';
import { RouterTestingModule } from '@angular/router/testing';

import { of, throwError } from 'rxjs';

import { NgbNavModule } from '@ng-bootstrap/ng-bootstrap';
import { ButtonModule } from 'carbon-components-angular';

import { ConfigurationService } from '~/app/shared/api/configuration.service';
import { CdTableFetchDataContext } from '~/app/shared/models/cd-table-fetch-data-context';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { SharedModule } from '~/app/shared/shared.module';
import { configureTestBed } from '~/testing/unit-test-helper';
import { ConfigurationComponent } from './configuration.component';
import { TableComponent } from '~/app/shared/datatable/table/table.component';

describe('ConfigurationComponent', () => {
  let component: ConfigurationComponent;
  let fixture: ComponentFixture<ConfigurationComponent>;

  configureTestBed({
    declarations: [ConfigurationComponent, TableComponent],
    imports: [
      BrowserAnimationsModule,
      SharedModule,
      FormsModule,
      NgbNavModule,
      ButtonModule,
      HttpClientTestingModule,
      RouterTestingModule
    ]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(ConfigurationComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  describe('collapsible value lists', () => {
    const row: any = { name: 'crush_location' };

    it('should be collapsed by default', () => {
      expect(component.isValueListExpanded(row)).toBe(false);
    });

    it('should toggle expanded state', () => {
      component.toggleValueList(row);
      expect(component.isValueListExpanded(row)).toBe(true);
      component.toggleValueList(row);
      expect(component.isValueListExpanded(row)).toBe(false);
    });

    it('should keep expanded state after the row object is replaced on refresh', () => {
      component.toggleValueList(row);
      expect(component.isValueListExpanded({ ...row })).toBe(true);
      expect(component.isValueListExpanded({ name: 'other_option' } as any)).toBe(false);
    });

    it('should not propagate the click to the table row', () => {
      const event = new MouseEvent('click');
      const spy = jest.spyOn(event, 'stopPropagation');
      component.toggleValueList(row, event);
      expect(spy).toHaveBeenCalled();
    });

    describe('template', () => {
      const renderValues = (count: number) => {
        const value = Array.from({ length: count }, (_, i) => ({
          section: `osd.${i}`,
          value: `host=node${i}`
        }));
        const host = document.createElement('div');
        const view = component.confValTpl.createEmbeddedView({
          data: { value, row: { name: 'crush_location' } }
        });
        view.detectChanges();
        view.rootNodes.forEach((n) => host.appendChild(n));
        return { host, view };
      };

      it('should render all values when the list is short', () => {
        const { host } = renderValues(component.collapsedValueLimit);
        expect(host.textContent).toContain(`osd.${component.collapsedValueLimit - 1}`);
        expect(host.querySelector('button')).toBeNull();
      });

      it('should render a preview and expand it on click', () => {
        const { host, view } = renderValues(444);
        const button = host.querySelector('button');
        expect(host.textContent).toContain(`osd.${component.collapsedValueLimit - 1}`);
        expect(host.textContent).not.toContain(`osd.${component.collapsedValueLimit}:`);
        expect(button.textContent).toContain(`${444 - component.collapsedValueLimit} more`);
        expect(button.getAttribute('aria-expanded')).toBe('false');

        button.click();
        view.detectChanges();
        expect(host.textContent).toContain('osd.443');
        expect(button.textContent).toContain('Show less');
        expect(button.getAttribute('aria-expanded')).toBe('true');
      });
    });

    describe('table refresh', () => {
      const setValueCount = (count: number) => {
        // Like getConfigurationList(): every refresh creates new row objects.
        component.data = [
          {
            name: 'crush_location',
            desc: '',
            level: 'basic',
            services: ['osd'],
            can_update_at_runtime: true,
            value: Array.from({ length: count }, (_, i) => ({
              section: `osd.${i}`,
              value: `host=node${i}`
            })),
            cdLink: '/configuration/crush_location'
          }
        ];
        fixture.detectChanges();
      };
      const valueCell = (): HTMLElement =>
        Array.from<HTMLElement>(fixture.nativeElement.querySelectorAll('tbody td')).find((td) =>
          td.textContent.includes('osd.0:')
        );
      const shownValues = () => valueCell().textContent.match(/osd\.\d+:/g).length;
      const toggleButton = (): HTMLButtonElement => valueCell().querySelector('button');

      beforeEach(() => {
        const cdTable: TableComponent = fixture.debugElement.query(
          By.directive(TableComponent)
        ).componentInstance;
        cdTable.ngAfterViewInit();
      });

      it('should show or hide the toggle when the number of values changes', () => {
        setValueCount(3);
        expect(shownValues()).toBe(3);
        expect(toggleButton()).toBeNull();

        setValueCount(8);
        expect(shownValues()).toBe(component.collapsedValueLimit);
        expect(toggleButton().textContent).toContain(`${8 - component.collapsedValueLimit} more`);

        setValueCount(4);
        expect(shownValues()).toBe(4);
        expect(toggleButton()).toBeNull();
      });

      it('should keep an expanded list expanded across refreshes', () => {
        setValueCount(8);
        toggleButton().click();
        fixture.detectChanges();
        expect(shownValues()).toBe(8);

        setValueCount(12);
        expect(shownValues()).toBe(12);
        expect(toggleButton().textContent).toContain('Show less');

        // Dropping below the limit hides the toggle but the option stays expanded.
        setValueCount(4);
        expect(toggleButton()).toBeNull();
        setValueCount(9);
        expect(shownValues()).toBe(9);
        expect(toggleButton().textContent).toContain('Show less');
      });
    });
  });

  describe('columns', () => {
    it('should define the expected columns in order', () => {
      expect(component.columns.map((c) => c.prop)).toEqual([
        'name',
        'desc',
        'value',
        'default',
        'can_update_at_runtime'
      ]);
    });

    it('should render a header for every column', () => {
      const cdTable: TableComponent = fixture.debugElement.query(
        By.directive(TableComponent)
      ).componentInstance;
      cdTable.ngAfterViewInit();
      fixture.detectChanges();
      const headers = Array.from<HTMLElement>(
        fixture.nativeElement.querySelectorAll('thead th .cds--table-sort__flex')
      ).map((label) => label.getAttribute('title'));
      expect(headers).toEqual(component.columns.map((column) => column.name));
    });
  });

  describe('getConfigurationList', () => {
    let configurationService: ConfigurationService;
    let context: CdTableFetchDataContext;

    beforeEach(() => {
      configurationService = TestBed.inject(ConfigurationService);
      context = new CdTableFetchDataContext(() => undefined);
      jest.spyOn(context, 'error');
    });

    it('should add an encoded cdLink to every option', () => {
      jest
        .spyOn(configurationService, 'getConfigData')
        .mockReturnValue(of([{ name: 'osd_max_backfills' }, { name: 'mgr/cephadm/a b' }]));
      component.getConfigurationList(context);
      expect(component.data.map((o) => o.cdLink)).toEqual([
        '/configuration/osd_max_backfills',
        '/configuration/mgr%2Fcephadm%2Fa%20b'
      ]);
      expect(context.error).not.toHaveBeenCalled();
    });

    it('should keep the original option fields', () => {
      const option = { name: 'osd_max_backfills', level: 'basic', can_update_at_runtime: true };
      jest.spyOn(configurationService, 'getConfigData').mockReturnValue(of([option]));
      component.getConfigurationList(context);
      expect(component.data[0]).toEqual({ ...option, cdLink: '/configuration/osd_max_backfills' });
    });

    it('should fall back to an empty list if the response is not an array', () => {
      jest.spyOn(configurationService, 'getConfigData').mockReturnValue(of(null));
      component.getConfigurationList(context);
      expect(component.data).toEqual([]);
    });

    it('should report an error to the table context if the request fails', () => {
      jest
        .spyOn(configurationService, 'getConfigData')
        .mockReturnValue(throwError(() => new Error('boom')));
      component.getConfigurationList(context);
      expect(context.error).toHaveBeenCalled();
    });
  });

  describe('isEditable', () => {
    const select = (...options: any[]) => {
      const selection = new CdTableSelection();
      selection.selected = options;
      component.updateSelection(selection);
      return selection;
    };

    it('should not be editable without a selection', () => {
      expect(component.isEditable(select())).toBe(false);
    });

    it('should not be editable with multiple rows selected', () => {
      const selection = select(
        { name: 'a', can_update_at_runtime: true },
        { name: 'b', can_update_at_runtime: true }
      );
      expect(component.isEditable(selection)).toBe(false);
    });

    it('should follow can_update_at_runtime for a single option', () => {
      expect(component.isEditable(select({ name: 'osd_foo', can_update_at_runtime: true }))).toBe(
        true
      );
      expect(component.isEditable(select({ name: 'osd_foo', can_update_at_runtime: false }))).toBe(
        false
      );
    });

    it('should always allow editing rgw options', () => {
      expect(component.isEditable(select({ name: 'rgw_foo', can_update_at_runtime: false }))).toBe(
        true
      );
    });

    it('should disable the edit action based on the selection', () => {
      const edit = component.tableActions[0];
      select({ name: 'osd_foo', can_update_at_runtime: false });
      expect(edit.disable(undefined)).toBe(true);
      select({ name: 'osd_foo', can_update_at_runtime: true });
      expect(edit.disable(undefined)).toBe(false);
    });

    it('should link the edit action to the selected option', () => {
      select({ name: 'mgr/cephadm/a b', can_update_at_runtime: true });
      expect(component.tableActions[0].routerLink()).toBe(
        '/configuration/edit/mgr%2Fcephadm%2Fa%20b'
      );
    });
  });

  describe('filters', () => {
    const filter = (prop: string) => component.filters.find((f) => f.prop === prop);
    const apply = (prop: string, value: string, row: any): boolean =>
      filter(prop).filterPredicate(row, value);

    it('should offer all the expected filters', () => {
      expect(component.filters.map((f) => f.prop)).toEqual([
        'modified',
        'level',
        'services',
        'source',
        'module',
        'category'
      ]);
    });

    it('should show only modified options by default', () => {
      expect(filter('modified').filterInitValue).toBe('yes');
    });

    describe('modified', () => {
      it('should match options that have a value for "yes"', () => {
        expect(apply('modified', 'yes', { value: [] })).toBe(true);
        expect(apply('modified', 'yes', {})).toBe(false);
      });

      it('should match options without a value for "no"', () => {
        expect(apply('modified', 'no', {})).toBe(true);
        expect(apply('modified', 'no', { value: [] })).toBe(false);
      });

      it('should not match unknown values', () => {
        expect(apply('modified', 'maybe', { value: [] })).toBe(false);
      });
    });

    describe('level', () => {
      it('should include every level up to the selected one', () => {
        expect(apply('level', 'basic', { level: 'basic' })).toBe(true);
        expect(apply('level', 'basic', { level: 'advanced' })).toBe(false);
        expect(apply('level', 'basic', { level: 'dev' })).toBe(false);

        expect(apply('level', 'advanced', { level: 'basic' })).toBe(true);
        expect(apply('level', 'advanced', { level: 'advanced' })).toBe(true);
        expect(apply('level', 'advanced', { level: 'dev' })).toBe(false);

        expect(apply('level', 'dev', { level: 'basic' })).toBe(true);
        expect(apply('level', 'dev', { level: 'advanced' })).toBe(true);
        expect(apply('level', 'dev', { level: 'dev' })).toBe(true);
      });
    });

    describe('services', () => {
      it('should match options that belong to the service', () => {
        expect(apply('services', 'osd', { services: ['osd', 'mon'] })).toBe(true);
        expect(apply('services', 'rgw', { services: ['osd', 'mon'] })).toBe(false);
      });
    });

    describe('source', () => {
      it('should match options with the given source', () => {
        expect(apply('source', 'mon', { source: 'mon' })).toBe(true);
        expect(apply('source', 'mgr_module', { source: 'mon' })).toBe(false);
      });

      it('should not match options without a source', () => {
        expect(apply('source', 'mon', {})).toBe(false);
      });
    });

    describe('module', () => {
      it('should match cephadm options', () => {
        expect(apply('module', 'cephadm', { name: 'mgr/cephadm/use_repo_digest' })).toBe(true);
        expect(apply('module', 'cephadm', { name: 'mgr/dashboard/foo' })).toBe(false);
        expect(apply('module', 'cephadm', {})).toBeFalsy();
      });

      it('should not match other modules', () => {
        expect(apply('module', 'other', { name: 'mgr/cephadm/foo' })).toBe(false);
      });
    });

    describe('category', () => {
      it.each(['mgr/cephadm/certificate_foo', 'rgw_ssl_foo', 'mon_tls_foo', 'foo_CERT'])(
        'should match the certificate option %s',
        (name) => {
          expect(apply('category', 'certificate', { name })).toBe(true);
        }
      );

      it('should not match unrelated options', () => {
        expect(apply('category', 'certificate', { name: 'osd_max_backfills' })).toBe(false);
      });

      it('should not match other categories', () => {
        expect(apply('category', 'other', { name: 'certificate' })).toBe(false);
      });
    });
  });
});
