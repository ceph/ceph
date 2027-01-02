import { HttpClientTestingModule } from '@angular/common/http/testing';
import { DebugElement } from '@angular/core';
import { ComponentFixture, TestBed } from '@angular/core/testing';
import { By } from '@angular/platform-browser';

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

describe('RgwMultisiteDetailsComponent', () => {
  let component: RgwMultisiteDetailsComponent;
  let fixture: ComponentFixture<RgwMultisiteDetailsComponent>;
  let debugElement: DebugElement;
  let modalService: ModalCdsService;

  configureTestBed({
    declarations: [RgwMultisiteDetailsComponent],
    imports: [HttpClientTestingModule, SharedModule, RouterTestingModule, NgbNavModule],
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
  describe('isDeleteDisabled', () => {
    const node = (data: object) => ({ data }) as any;

    beforeEach(() => {
      component.realms = [
        { id: 'realm-a', name: 'a' },
        { id: 'realm-b', name: 'b' },
        { id: 'realm-empty', name: 'empty' }
      ] as any;
      component.zonegroups = [
        { id: 'zg-1', realm_id: 'realm-a', is_master: true },
        { id: 'zg-2', realm_id: 'realm-a', is_master: false },
        { id: 'zg-3', realm_id: 'realm-b', is_master: true }
      ] as any;
      component.zones = [{ id: 'z-1' }, { id: 'z-2' }, { id: 'z-3' }] as any;
    });

    it('should not allow deleting a realm that still contains zonegroups', () => {
      const result = component.isDeleteDisabled(node({ type: 'realm', id: 'realm-a' }));
      expect(result.isDisabled).toBe(true);
      expect(result.deleteTitle).toBe(
        $localize`You can not delete a realm that still contains zonegroups`
      );
    });

    it('should allow deleting a realm without zonegroups', () => {
      const result = component.isDeleteDisabled(node({ type: 'realm', id: 'realm-empty' }));
      expect(result.isDisabled).toBe(false);
    });

    it('should not allow deleting a master zonegroup, even if other realms have one', () => {
      const result = component.isDeleteDisabled(
        node({ type: 'zonegroup', id: 'zg-1', is_master: true })
      );
      expect(result.isDisabled).toBe(true);
      expect(result.deleteTitle).toBe(
        $localize`You can not delete the master zonegroup from the dashboard. Use radosgw-admin to delete it.`
      );
    });

    it('should allow deleting a non-master zonegroup', () => {
      const result = component.isDeleteDisabled(
        node({ type: 'zonegroup', id: 'zg-2', is_master: false })
      );
      expect(result.isDisabled).toBe(false);
    });

    it('should not allow deleting the default zonegroup', () => {
      const result = component.isDeleteDisabled(
        node({ type: 'zonegroup', id: 'zg-2', is_default: true })
      );
      expect(result.isDisabled).toBe(true);
    });

    it('should not allow deleting a master zone, even if its zonegroup has other zones', () => {
      const result = component.isDeleteDisabled(
        node({ type: 'zone', id: 'z-1', is_master: true, zone_zonegroup: { zones: [1, 2, 3] } })
      );
      expect(result.isDisabled).toBe(true);
      expect(result.deleteTitle).toBe($localize`You can not delete the master zone`);
    });

    it('should allow deleting a non-master zone', () => {
      const result = component.isDeleteDisabled(
        node({ type: 'zone', id: 'z-2', is_master: false })
      );
      expect(result.isDisabled).toBe(false);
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
});
