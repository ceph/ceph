import { Component, OnInit, ChangeDetectionStrategy } from '@angular/core';
import {
  UntypedFormArray,
  UntypedFormBuilder,
  UntypedFormControl,
  NgForm,
  Validators
} from '@angular/forms';
import { NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';
import _ from 'lodash';
import { RgwZonegroupService } from '~/app/shared/api/rgw-zonegroup.service';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { CdValidators } from '~/app/shared/forms/cd-validators';
import { NotificationService } from '~/app/shared/services/notification.service';
import { RgwRealm, RgwZone, RgwZonegroup } from '../models/rgw-multisite';
import { Icons } from '~/app/shared/enum/icons.enum';
import { SelectOption } from '~/app/shared/components/select/select-option.model';

@Component({
  selector: 'cd-rgw-multisite-zonegroup-form',
  templateUrl: './rgw-multisite-zonegroup-form.component.html',
  styleUrls: ['./rgw-multisite-zonegroup-form.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class RgwMultisiteZonegroupFormComponent implements OnInit {
  action: string;
  icons = Icons;
  multisiteZonegroupForm: CdFormGroup;
  editing = false;
  resource: string;
  realm: RgwRealm;
  zonegroup: RgwZonegroup;
  info: any;
  defaultsInfo: string[] = [];
  multisiteInfo: object[] = [];
  realmList: RgwRealm[] = [];
  zonegroupList: RgwZonegroup[] = [];
  zonegroupNames: string[];
  placementTargets: UntypedFormArray;
  newZonegroupName: string;
  zonegroupZoneNames: string[];
  labelsOption: Array<SelectOption> = [];
  zoneList: RgwZone[] = [];
  allZoneNames: string[];
  zgZoneNames: string[];
  zgZoneIds: string[];
  removedZones: string[];
  isRemoveMasterZone = false;
  addedZones: string[];
  disableDefault = false;
  disableMaster = false;
  isDefaultRealm = false;

  constructor(
    public activeModal: NgbActiveModal,
    public actionLabels: ActionLabelsI18n,
    public rgwZonegroupService: RgwZonegroupService,
    public notificationService: NotificationService,
    private formBuilder: UntypedFormBuilder
  ) {
    this.action = this.editing
      ? this.actionLabels.EDIT + this.resource
      : this.actionLabels.CREATE + this.resource;
    this.createForm();
  }

  createForm() {
    this.multisiteZonegroupForm = new CdFormGroup({
      default_zonegroup: new UntypedFormControl(false),
      zonegroupName: new UntypedFormControl(null, {
        validators: [
          Validators.required,
          CdValidators.custom('uniqueName', (zonegroupName: string) => {
            return (
              this.action === this.actionLabels.CREATE &&
              this.zonegroupNames &&
              this.zonegroupNames.indexOf(zonegroupName) !== -1
            );
          })
        ]
      }),
      master_zonegroup: new UntypedFormControl(false),
      selectedRealm: new UntypedFormControl(null),
      zonegroup_endpoints: new UntypedFormControl(null, {
        validators: [CdValidators.url, Validators.required]
      }),
      placementTargets: this.formBuilder.array([])
    });
  }

  // A default zonegroup can only exist in the default realm and
  // each realm can have only one master zonegroup
  onRealmChange(realmName: string) {
    if (this.action !== this.actionLabels.CREATE) {
      return;
    }
    const realm = this.realmList.find((r: RgwRealm) => r.name === realmName);
    const realmHasMaster =
      !!realm &&
      this.zonegroupList.some((zgp) => zgp.is_master === true && zgp.realm_id === realm.id);
    const masterControl = this.multisiteZonegroupForm.get('master_zonegroup');
    this.disableMaster = realmHasMaster;
    // The first zonegroup of a realm must be the master one
    masterControl.setValue(!realmHasMaster);
    masterControl.disable();

    const defaultControl = this.multisiteZonegroupForm.get('default_zonegroup');
    if (realmName !== this.defaultsInfo['defaultRealmName']) {
      this.disableDefault = true;
      defaultControl.setValue(false);
      defaultControl.disable();
    } else {
      this.disableDefault = false;
      defaultControl.enable();
    }
  }

  ngOnInit(): void {
    _.forEach(this.multisiteZonegroupForm.get('placementTargets'), (placementTarget) => {
      const fg = this.addPlacementTarget();
      fg.patchValue(placementTarget);
    });
    this.placementTargets = this.multisiteZonegroupForm.get('placementTargets') as UntypedFormArray;
    this.realmList =
      this.multisiteInfo[0] !== undefined && this.multisiteInfo[0].hasOwnProperty('realms')
        ? this.multisiteInfo[0]['realms']
        : [];
    this.zonegroupList =
      this.multisiteInfo[1] !== undefined && this.multisiteInfo[1].hasOwnProperty('zonegroups')
        ? this.multisiteInfo[1]['zonegroups']
        : [];
    this.zoneList =
      this.multisiteInfo[2] !== undefined && this.multisiteInfo[2].hasOwnProperty('zones')
        ? this.multisiteInfo[2]['zones']
        : [];
    this.zonegroupNames = this.zonegroupList.map((zonegroup) => {
      return zonegroup['name'];
    });
    let allZonegroupZonesList = this.zonegroupList.map((zonegroup: RgwZonegroup) => {
      return zonegroup['zones'];
    });
    const allZonegroupZonesInfo = allZonegroupZonesList.reduce(
      (accumulator, value) => accumulator.concat(value),
      []
    );
    const allZonegroupZonesNames = allZonegroupZonesInfo.map((zone) => {
      return zone['name'];
    });
    this.allZoneNames = this.zoneList.map((zone: RgwZone) => {
      return zone['name'];
    });
    this.allZoneNames = _.difference(this.allZoneNames, allZonegroupZonesNames);
    if (
      this.action === this.actionLabels.CREATE &&
      this.defaultsInfo['defaultRealmName'] !== null
    ) {
      this.multisiteZonegroupForm
        .get('selectedRealm')
        .setValue(this.defaultsInfo['defaultRealmName']);
      this.onRealmChange(this.defaultsInfo['defaultRealmName']);
    }
    if (this.action === this.actionLabels.EDIT) {
      this.multisiteZonegroupForm.get('zonegroupName').setValue(this.info.data.name);
      this.multisiteZonegroupForm.get('selectedRealm').setValue(this.info.data.parent);
      this.multisiteZonegroupForm.get('default_zonegroup').setValue(this.info.data.is_default);
      this.multisiteZonegroupForm.get('master_zonegroup').setValue(this.info.data.is_master);
      this.multisiteZonegroupForm
        .get('zonegroup_endpoints')
        .setValue(this.info.data.endpoints.toString());

      if (this.info.data.is_default) {
        this.multisiteZonegroupForm.get('default_zonegroup').disable();
      } else {
        this.isDefaultRealm = this.info.data.parent === this.defaultsInfo['defaultRealmName'];
        if (this.isDefaultRealm) {
          this.multisiteZonegroupForm.get('default_zonegroup').enable();
        } else {
          this.multisiteZonegroupForm.get('default_zonegroup').disable();
        }
      }
      // Master is read-only on edit in both directions
      this.multisiteZonegroupForm.get('master_zonegroup').disable();

      this.zonegroupZoneNames = this.info.data.zones.map((zone: { [x: string]: any }) => {
        return zone['name'];
      });
      this.zgZoneNames = this.info.data.zones.map((zone: { [x: string]: any }) => {
        return zone['name'];
      });
      this.zgZoneIds = this.info.data.zones.map((zone: { [x: string]: any }) => {
        return zone['id'];
      });
      const uniqueZones = new Set(this.allZoneNames);
      this.labelsOption = Array.from(uniqueZones).map((zone) => {
        return { enabled: true, name: zone, selected: false, description: null };
      });

      this.info.data.placement_targets.forEach((target: object) => {
        const fg = this.addPlacementTarget();
        let data = {
          placement_id: target['name'],
          tags: target['tags'].join(','),
          storage_class:
            typeof target['storage_classes'] === 'string'
              ? target['storage_classes']
              : target['storage_classes'].join(',')
        };
        fg.patchValue(data);
      });
    }
  }

  submit() {
    const values = this.multisiteZonegroupForm.getRawValue();
    if (this.action === this.actionLabels.CREATE) {
      this.realm = new RgwRealm();
      this.realm.name = values['selectedRealm'];
      this.zonegroup = new RgwZonegroup();
      this.zonegroup.name = values['zonegroupName'];
      this.zonegroup.endpoints = values['zonegroup_endpoints'];
      this.rgwZonegroupService
        .create(this.realm, this.zonegroup, values['default_zonegroup'], values['master_zonegroup'])
        .subscribe(
          () => {
            this.notificationService.show(
              NotificationType.success,
              $localize`Zonegroup: '${values['zonegroupName']}' created successfully`
            );
            this.activeModal.close();
          },
          () => {
            this.multisiteZonegroupForm.setErrors({ cdSubmitButton: true });
          }
        );
    } else if (this.action === this.actionLabels.EDIT) {
      this.removedZones = _.difference(this.zgZoneNames, this.zonegroupZoneNames);
      const masterZoneName = this.info.data.zones.filter(
        (zone: any) => zone.id === this.info.data.master_zone
      );
      this.isRemoveMasterZone = this.removedZones.includes(masterZoneName[0].name);
      if (this.isRemoveMasterZone) {
        this.multisiteZonegroupForm.setErrors({ cdSubmitButton: true });
        return;
      }
      this.addedZones = _.difference(this.zonegroupZoneNames, this.zgZoneNames);
      this.realm = new RgwRealm();
      this.realm.name = values['selectedRealm'];
      this.zonegroup = new RgwZonegroup();
      this.zonegroup.name = this.info.data.name;
      this.newZonegroupName = values['zonegroupName'];
      this.zonegroup.endpoints = values['zonegroup_endpoints'].toString();
      this.zonegroup.placement_targets = values['placementTargets'];
      this.rgwZonegroupService
        .update(
          this.realm,
          this.zonegroup,
          this.newZonegroupName,
          values['default_zonegroup'],
          values['master_zonegroup'],
          this.removedZones,
          this.addedZones
        )
        .subscribe(
          () => {
            this.notificationService.show(
              NotificationType.success,
              $localize`Zonegroup: '${values['zonegroupName']}' updated successfully`
            );
            this.activeModal.close();
          },
          () => {
            this.multisiteZonegroupForm.setErrors({ cdSubmitButton: true });
          }
        );
    }
  }

  addPlacementTarget() {
    this.placementTargets = this.multisiteZonegroupForm.get('placementTargets') as UntypedFormArray;
    const fg = new CdFormGroup({
      placement_id: new UntypedFormControl('', {
        validators: [Validators.required]
      }),
      tags: new UntypedFormControl(''),
      storage_class: new UntypedFormControl([])
    });
    this.placementTargets.push(fg);
    return fg;
  }

  trackByFn(index: number) {
    return index;
  }

  removePlacementTarget(index: number) {
    this.placementTargets = this.multisiteZonegroupForm.get('placementTargets') as UntypedFormArray;
    this.placementTargets.removeAt(index);
  }

  showError(index: number, control: string, formDir: NgForm, x: string) {
    return (<any>this.multisiteZonegroupForm.controls.placementTargets).controls[index].showError(
      control,
      formDir,
      x
    );
  }
}
