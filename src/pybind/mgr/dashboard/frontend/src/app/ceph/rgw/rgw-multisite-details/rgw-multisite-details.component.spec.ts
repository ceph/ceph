import { HttpClientTestingModule } from '@angular/common/http/testing';
import { DebugElement } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { By } from '@angular/platform-browser';
import { TreeviewModule } from 'carbon-components-angular';
import { SharedModule } from '~/app/shared/shared.module';

import { RgwMultisiteDetailsComponent } from './rgw-multisite-details.component';
import { RouterTestingModule } from '@angular/router/testing';
import { configureTestBed } from '~/testing/unit-test-helper';
import { NgbNavModule, NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';
import { ModalCdsService } from '~/app/shared/services/modal-cds.service';
import { RgwMultisiteRealmFormComponent } from '../rgw-multisite-realm-form/rgw-multisite-realm-form.component';
import { TableActionsComponent } from '~/app/shared/datatable/table-actions/table-actions.component';
import { Icons } from '~/app/shared/enum/icons.enum';
import { CdTableSelection } from '~/app/shared/models/cd-table-selection';
import { Permission, Permissions } from '~/app/shared/models/permissions';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { RgwMultisiteZoneDeletionFormComponent } from '../models/rgw-multisite-zone-deletion-form/rgw-multisite-zone-deletion-form.component';
import { RgwMultisiteZonegroupDeletionFormComponent } from '../models/rgw-multisite-zonegroup-deletion-form/rgw-multisite-zonegroup-deletion-form.component';
import { DeleteConfirmationModalComponent } from '~/app/shared/components/delete-confirmation-modal/delete-confirmation-modal.component';

describe('RgwMultisiteDetailsComponent', () => {
  let component: RgwMultisiteDetailsComponent;
  let fixture: ComponentFixture<RgwMultisiteDetailsComponent>;
  let debugElement: DebugElement;
  let modalService: ModalCdsService;

  configureTestBed({
    declarations: [RgwMultisiteDetailsComponent],
    imports: [
      HttpClientTestingModule,
      TreeviewModule,
      SharedModule,
      RouterTestingModule,
      NgbNavModule
    ],
    providers: [NgbActiveModal]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(RgwMultisiteDetailsComponent);
    component = fixture.componentInstance;
    debugElement = fixture.debugElement;
    modalService = TestBed.inject(ModalCdsService);
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should display right title', () => {
    const span = debugElement.nativeElement.querySelector('.card-header');
    expect(span.textContent.trim()).toBe('Topology Viewer');
  });

  it('should call openModal to open realm modal', () => {
    const entity = { data: { type: 'realm' } };
    const edit = true;

    spyOn(modalService, 'show');

    component.openModal(entity, edit);

    expect(modalService.show).toHaveBeenCalledWith(RgwMultisiteRealmFormComponent, {
      resource: 'realm',
      action: component.actionLabels.EDIT,
      info: entity,
      defaultsInfo: component.defaultsInfo,
      multisiteInfo: component.multisiteInfo
    });
  });

  describe('abstractTreeData active node refresh', () => {
    const realm = { id: 'realm-1', name: 'realm1' };
    const zoneInZonegroup = {
      id: 'zone-1',
      name: 'zone1',
      endpoints: ['http://a:80'],
      tier_type: 'cloud'
    };
    const zonegroup = {
      id: 'zg-1',
      name: 'zg1',
      realm_id: 'realm-1',
      is_master: true,
      master_zone: 'zone-1',
      endpoints: ['http://a:80'],
      placement_targets: [],
      default_placement: 'default-placement',
      zones: [zoneInZonegroup]
    };
    const zone = {
      id: 'zone-1',
      name: 'zone1',
      endpoints: ['http://a:80'],
      system_key: { access_key: 'ak', secret_key: 'sk' }
    };

    const buildInfo = (overrides: { realms?: any[]; zonegroups?: any[]; zones?: any[] } = {}) =>
      [
        { realms: overrides.realms ?? [realm], default_realm: 'realm-1' },
        { zonegroups: overrides.zonegroups ?? [zonegroup], default_zonegroup: 'zg-1' },
        { zones: overrides.zones ?? [zone], default_zone: 'zone-1' }
      ] as [object, object, object];

    const refresh = (info: [object, object, object]) => component['abstractTreeData'](info);

    it('should not touch metadata when there is no active node', () => {
      component.metadata = { foo: 'bar' };
      component.activeNodeId = undefined;

      refresh(buildInfo());

      expect(component.metadata).toEqual({ foo: 'bar' });
      expect(component.metadataTitle).toBeUndefined();
    });

    it('should refresh metadata and title of an active realm', () => {
      component.activeNodeId = 'realm-1';
      component.metadata = { id: 'realm-1', name: 'old-name' };

      refresh(buildInfo());

      expect(component.metadata).toEqual(realm);
      expect(component.metadataTitle).toBe('realm1');
      expect(component.activeNodeId).toBe('realm-1');
    });

    it('should refresh metadata and title of an active zonegroup', () => {
      component.activeNodeId = 'zg-1';
      component.metadata = { id: 'zg-1', name: 'old-name' };

      refresh(buildInfo());

      expect(component.metadata).toEqual(zonegroup);
      expect(component.metadataTitle).toBe('zg1');
    });

    it('should prefer the zonegroup zone entry for an active zone', () => {
      component.activeNodeId = 'zone-1';
      component.metadata = undefined;

      refresh(buildInfo());

      expect(component.metadata).toEqual(zoneInZonegroup);
      expect(component.metadataTitle).toBe('zone1');
    });

    it('should fall back to the standalone zone when no zonegroup lists it', () => {
      component.activeNodeId = 'zone-1';

      refresh(buildInfo({ realms: [], zonegroups: [], zones: [zone] }));

      expect(component.metadata).toEqual(zone);
      expect(component.metadataTitle).toBe('zone1');
    });

    it('should keep the same metadata reference when the content is unchanged', () => {
      component.activeNodeId = 'zg-1';
      const existing = { ...zonegroup, zones: [{ ...zoneInZonegroup }] };
      component.metadata = existing;

      refresh(buildInfo());

      expect(component.metadata).toBe(existing);
    });

    it('should replace metadata when the entity was updated', () => {
      component.activeNodeId = 'zg-1';
      component.metadata = zonegroup;
      const updated = { ...zonegroup, endpoints: ['http://b:80'] };

      refresh(buildInfo({ zonegroups: [updated] }));

      expect(component.metadata).toEqual(updated);
      expect(component.metadata).not.toBe(zonegroup);
    });

    it('should clear metadata and active node when the entity was deleted', () => {
      component.activeNodeId = 'realm-1';
      component.metadata = realm;
      component.metadataTitle = 'realm1';

      refresh(buildInfo({ realms: [] }));

      expect(component.metadata).toBeUndefined();
      expect(component.metadataTitle).toBeUndefined();
      expect(component.activeNodeId).toBeUndefined();
    });
  });

  describe('disableActions', () => {
    it('should return true when rgw.create is false', () => {
      component.permissions = new Permissions({ rgw: ['read'] });
      expect(component.disableActions).toBe(true);
    });

    it('should return false when rgw.create is true', () => {
      component.permissions = new Permissions({ rgw: ['read', 'create'] });
      expect(component.disableActions).toBe(false);
    });
  });

  describe('getDisable without a default realm', () => {
    beforeEach(() => {
      component.defaultRealmId = '';
    });

    it('should keep editing a realm, zonegroup or zone enabled', () => {
      expect(component.getDisable('realm')).toBe(false);
      expect(component.getDisable('zonegroup')).toBe(false);
      expect(component.getDisable('zone')).toBe(false);
    });

    it('should disable creating a zonegroup', () => {
      expect(component.getDisable()).toBe(component.messages.noDefaultRealm);
    });
  });
  describe('getDisable scoped to the realm of the node', () => {
    beforeEach(() => {
      component.defaultRealmId = 'realm-default';
      component.realms = [
        { id: 'realm-default', name: 'default-realm' },
        { id: 'realm-new', name: 'qa-test' }
      ] as any;
      component.zonegroups = [
        { id: 'zg-1', name: 'zg1', realm_id: 'realm-default', master_zone: 'zone-1' },
        { id: 'zg-2', name: 'zg2', realm_id: 'realm-new', master_zone: '' }
      ] as any;
    });

    it('should not be blocked by a zonegroup without a master zone in another realm', () => {
      const realmNode = { data: { type: 'realm', name: 'default-realm' } };
      const zonegroupNode = { data: { type: 'zonegroup', name: 'zg1', parent: 'default-realm' } };
      expect(component.getDisable('realm', realmNode)).toBe(false);
      expect(component.getDisable('zonegroup', zonegroupNode)).toBe(false);
    });

    it('should be blocked by a zonegroup without a master zone in the same realm', () => {
      const zonegroupNode = { data: { type: 'zonegroup', name: 'zg2', parent: 'qa-test' } };
      const zoneNode = { data: { type: 'zone', name: 'z', second_parent: 'qa-test' } };
      expect(component.getDisable('zonegroup', zonegroupNode)).toBe(
        component.messages.noMasterZone
      );
      expect(component.getDisable('zone', zoneNode)).toBe(component.messages.noMasterZone);
    });
  });

  describe('multisite create table actions', () => {
    const createFixture = (rgwPermissions: string[]) => {
      spyOn(TestBed.inject(AuthStorageService), 'getPermissions').and.returnValue(
        new Permissions({ rgw: rgwPermissions, 'config-opt': ['read'] })
      );
      const testFixture = TestBed.createComponent(RgwMultisiteDetailsComponent);
      testFixture.detectChanges();
      return testFixture;
    };

    const getMultisiteTableActions = (
      testFixture: ComponentFixture<RgwMultisiteDetailsComponent>
    ): TableActionsComponent =>
      testFixture.debugElement.query(By.css('cd-table-actions.multisite-actions'))
        .componentInstance;

    it('should pass disabled=true to TableActionsComponent when rgw.create is false', () => {
      const testFixture = createFixture(['read']);
      const tableActions = getMultisiteTableActions(testFixture);
      const button = testFixture.debugElement.query(
        By.css('cd-table-actions.multisite-actions button.cds--btn--tertiary')
      );

      expect(testFixture.componentInstance.disableActions).toBe(true);
      expect(tableActions.disabled).toBe(true);
      expect(button.nativeElement.disabled).toBe(true);
    });

    it('should pass disabled=false to TableActionsComponent when rgw.create is true', () => {
      const testFixture = createFixture(['read', 'create']);
      const tableActions = getMultisiteTableActions(testFixture);
      const button = testFixture.debugElement.query(
        By.css('cd-table-actions.multisite-actions button.cds--btn--tertiary')
      );

      expect(testFixture.componentInstance.disableActions).toBe(false);
      expect(tableActions.disabled).toBe(false);
      expect(button.nativeElement.disabled).toBe(false);
    });
  });

  describe('TableActionsComponent disabled input', () => {
    const createTableActionsFixture = (disabled: boolean) => {
      const tableActionsFixture = TestBed.createComponent(TableActionsComponent);
      const tableActionsComponent = tableActionsFixture.componentInstance;
      tableActionsComponent.permission = new Permission(['create']);
      tableActionsComponent.dropDownOnly = 'Actions';
      tableActionsComponent.dropDownOnlyBtnColor = 'tertiary';
      tableActionsComponent.tableActions = [
        { permission: 'create', icon: Icons.add, name: 'Create Realm', click: () => undefined }
      ];
      tableActionsComponent.selection = new CdTableSelection();
      tableActionsComponent.disabled = disabled;
      tableActionsFixture.detectChanges();
      return tableActionsFixture;
    };

    const getDropdownTriggerButton = (
      tableActionsFixture: ComponentFixture<TableActionsComponent>
    ) => tableActionsFixture.debugElement.query(By.css('button.cds--btn--tertiary'));

    it('should disable the trigger button when disabled is true', () => {
      const tableActionsFixture = createTableActionsFixture(true);
      const button = getDropdownTriggerButton(tableActionsFixture);

      expect(tableActionsFixture.componentInstance.disabled).toBe(true);
      expect(button.nativeElement.disabled).toBe(true);
    });

    it('should enable the trigger button when disabled is false', () => {
      const tableActionsFixture = createTableActionsFixture(false);
      const button = getDropdownTriggerButton(tableActionsFixture);

      expect(tableActionsFixture.componentInstance.disabled).toBe(false);
      expect(button.nativeElement.disabled).toBe(false);
    });
  });

  describe('delete action', () => {
    const entity = (id: string, name: string, extra = {}) => ({
      id,
      name,
      endpoints: ['http://a:80'],
      ...extra
    });
    const zone = (id: string, name: string) => ({
      ...entity(id, name),
      system_key: { access_key: 'ak', secret_key: 'sk' }
    });
    const zonegroup = (id: string, name: string, extra = {}) =>
      entity(id, name, {
        realm_id: 'r1',
        placement_targets: [],
        default_placement: 'default-placement',
        ...extra
      });

    // Tree order: realm1, zg1, zone1, zone2, zg2, zone3, realm2
    const buildInfo = (zg2Zones: any[] = [entity('z3', 'zone3')]) =>
      [
        { realms: [entity('r1', 'realm1'), entity('r2', 'realm2')], default_realm: 'r1' },
        {
          zonegroups: [
            zonegroup('g1', 'zg1', {
              is_master: true,
              master_zone: 'z1',
              zones: [entity('z1', 'zone1'), entity('z2', 'zone2')]
            }),
            zonegroup('g2', 'zg2', { is_master: false, master_zone: 'z3', zones: zg2Zones })
          ],
          default_zonegroup: 'g1'
        },
        {
          zones: [zone('z1', 'zone1'), zone('z2', 'zone2'), zone('z3', 'zone3')],
          default_zone: 'z1'
        }
      ] as [object, object, object];

    const renderTree = (info = buildInfo()) => {
      component.nodes = component['abstractTreeData'](info);
      fixture.detectChanges();
    };

    const select = (index: number) => {
      const labels = fixture.nativeElement.querySelectorAll('.cds--tree-node__label');
      labels[index].dispatchEvent(new Event('click', { bubbles: true }));
      fixture.detectChanges();
    };

    const deleteButton = (index: number): HTMLButtonElement => {
      const groups = fixture.nativeElement.querySelectorAll('.align-inline-btns');
      return groups[index].querySelectorAll('button')[1];
    };

    it('should keep the same delete button when the polled tree data is refreshed', () => {
      renderTree();
      select(3);
      const button = deleteButton(3);
      const nodeCount = fixture.nativeElement.querySelectorAll('.cds--tree-node__label').length;

      // every poll builds new node objects from the same data
      renderTree();

      expect(button.isConnected).toBe(true);
      expect(deleteButton(3)).toBe(button);
      expect(fixture.nativeElement.querySelectorAll('.cds--tree-node__label').length).toBe(
        nodeCount
      );
    });

    it('should render an edit and delete button for every node', () => {
      renderTree();
      const groups = fixture.nativeElement.querySelectorAll('.align-inline-btns');
      expect(groups.length).toBe(7);
      groups.forEach((group: HTMLElement) => {
        expect(group.querySelectorAll('button').length).toBe(2);
      });
    });

    it('should open the confirmation modal when deleting an eligible realm', () => {
      renderTree();
      spyOn(modalService, 'show');
      select(6);
      expect(component.activeNodeId).toBe('r2');
      expect(deleteButton(6).disabled).toBe(false);
      deleteButton(6).click();
      expect(modalService.show).toHaveBeenCalledWith(
        DeleteConfirmationModalComponent,
        expect.objectContaining({ itemNames: ['realm2'] })
      );
    });

    it('should open the zonegroup deletion form when deleting an eligible zonegroup', () => {
      renderTree();
      spyOn(modalService, 'show');
      select(4);
      expect(deleteButton(4).disabled).toBe(false);
      deleteButton(4).click();
      expect(modalService.show).toHaveBeenCalledWith(RgwMultisiteZonegroupDeletionFormComponent, {
        zonegroup: expect.objectContaining({ name: 'zg2', type: 'zonegroup' })
      });
    });

    it('should open the zone deletion form when deleting an eligible zone', () => {
      renderTree();
      spyOn(modalService, 'show');
      select(3);
      expect(deleteButton(3).disabled).toBe(false);
      deleteButton(3).click();
      expect(modalService.show).toHaveBeenCalledWith(RgwMultisiteZoneDeletionFormComponent, {
        zone: expect.objectContaining({ name: 'zone2', type: 'zone' })
      });
    });

    it('should keep the default zonegroup, default zone and last master zone protected', () => {
      renderTree();
      spyOn(modalService, 'show');
      [1, 2, 5].forEach((index) => {
        select(index);
        expect(deleteButton(index).disabled).toBe(true);
        deleteButton(index).click();
      });
      expect(modalService.show).not.toHaveBeenCalled();
    });

    it('should keep the delete button of a secondary zone disabled', () => {
      renderTree(buildInfo([entity('z3', 'zone3'), entity('z4', 'zone4')]));
      // zone4 is listed by the zonegroup but unknown to the zone list
      const secondary = fixture.nativeElement.querySelectorAll('.align-inline-btns')[6];
      expect(secondary.querySelectorAll('button')[0].disabled).toBe(true);
      expect(secondary.querySelectorAll('button')[1].disabled).toBe(true);
    });

    describe('isDeleteDisabled', () => {
      const node = (data: object) => ({ data }) as any;

      it('should protect the only default realm using the template node data', () => {
        component.realms = [{ id: 'r1' }] as any;
        expect(
          component.isDeleteDisabled(node({ type: 'realm', is_default: true })).isDisabled
        ).toBe(true);
        component.realms = [{ id: 'r1' }, { id: 'r2' }] as any;
        expect(
          component.isDeleteDisabled(node({ type: 'realm', is_default: true })).isDisabled
        ).toBe(false);
      });

      it('should protect the only zonegroup and the only master zonegroup', () => {
        component.zonegroups = [{ is_master: true }] as any;
        expect(component.isDeleteDisabled(node({ type: 'zonegroup' })).isDisabled).toBe(true);
        component.zonegroups = [{ is_master: true }, { is_master: false }] as any;
        expect(
          component.isDeleteDisabled(node({ type: 'zonegroup', is_master: true })).isDisabled
        ).toBe(true);
      });

      it('should protect the only zone', () => {
        component.zones = [{ id: 'z1' }] as any;
        expect(component.isDeleteDisabled(node({ type: 'zone' })).isDisabled).toBe(true);
      });
    });
  });
});
