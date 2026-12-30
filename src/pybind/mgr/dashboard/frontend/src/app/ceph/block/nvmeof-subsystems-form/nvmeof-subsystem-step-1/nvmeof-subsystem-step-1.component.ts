import { Component, Input, OnInit, ChangeDetectionStrategy } from '@angular/core';
import { forkJoin, of } from 'rxjs';
import { shareReplay } from 'rxjs/operators';
import { UntypedFormControl, Validators } from '@angular/forms';
import { NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';

import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { CdValidators } from '~/app/shared/forms/cd-validators';

import { NvmeofService } from '~/app/shared/api/nvmeof.service';
import { TearsheetStep } from '~/app/shared/models/tearsheet-step';
import { Host } from '~/app/shared/models/host.interface';
import { LISTENER_MODE, ListenerItem } from '~/app/shared/models/nvmeof';
import { CephServiceSpec } from '~/app/shared/models/service.interface';

@Component({
  selector: 'cd-nvmeof-subsystem-step-one',
  templateUrl: './nvmeof-subsystem-step-1.component.html',
  styleUrls: ['./nvmeof-subsystem-step-1.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class NvmeofSubsystemsStepOneComponent implements OnInit, TearsheetStep {
  @Input() group!: string;
  @Input() subsystemNQN: string;
  @Input() listenersOnly = false;
  formGroup: CdFormGroup;
  action: string;
  pageURL: string;
  INVALID_TEXTS = {
    required: $localize`This field is required`,
    nqnPattern: $localize`Expected NQN format is "nqn.$year-$month.$reverseDomainName:$utf8-string" or "nqn.2014-08.org.nvmexpress:uuid:$UUID-string"`,
    notUnique: $localize`This NQN is already in use`,
    maxLength: $localize`An NQN may not be more than 223 bytes in length.`
  };

  hosts: ListenerItem[] = [];
  gwGroupNetworkMasks: string[] = [];
  hasGroupNetworkMask = false;
  LISTENER_MODE = LISTENER_MODE;
  listenerMode: string = this.LISTENER_MODE.AUTO_FETCH;

  constructor(
    public actionLabels: ActionLabelsI18n,
    public activeModal: NgbActiveModal,
    private nvmeofService: NvmeofService
  ) {}

  DEFAULT_NQN = 'nqn.2001-07.com.ceph:' + Date.now();
  NQN_REGEX =
    /^nqn\.(19|20)\d\d-(0[1-9]|1[0-2])\.\D{2,3}(\.[A-Za-z0-9-]+)+(:[A-Za-z0-9-\.]+(:[A-Za-z0-9-\.]+)*)$/;
  NQN_REGEX_UUID =
    /^nqn\.2014-08\.org\.nvmexpress:uuid:[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

  customNQNValidator = CdValidators.custom(
    'nqnPattern',
    (nqnInput: string) =>
      !!nqnInput && !(this.NQN_REGEX.test(nqnInput) || this.NQN_REGEX_UUID.test(nqnInput))
  );

  ngOnInit() {
    this.createForm();
    this.setHosts();
  }

  setHosts() {
    const groups$ =
      this.group && !this.listenersOnly
        ? this.nvmeofService.listGatewayGroups().pipe(shareReplay(1))
        : of(null);
    const hosts$ = this.nvmeofService.getHostsForGroup(
      this.group,
      this.listenersOnly ? undefined : groups$
    );
    const listeners$ =
      this.listenersOnly && this.subsystemNQN
        ? this.nvmeofService.listListeners(this.subsystemNQN, this.group)
        : of(null);

    forkJoin([hosts$, listeners$, groups$]).subscribe(
      ([nvmeofGwNodes, existingListeners, gatewayGroups]: [Host[], any, CephServiceSpec[][]]) => {
        const listeners = Array.isArray(existingListeners)
          ? existingListeners
          : existingListeners?.listeners || [];
        const consumedHosts = new Set(listeners.map((l: any) => l.host_name));
        this.hosts = nvmeofGwNodes
          .map((h) => ({ content: h.hostname, addr: h.addr }))
          .filter((h) => !consumedHosts.has(h.content));

        if (this.listenersOnly) {
          return;
        }

        const currentGroup = gatewayGroups?.[0]?.find(
          (g: CephServiceSpec) => g?.spec?.group === this.group
        );
        const masks = currentGroup?.spec?.listener_network_masks;
        if (masks && masks.length > 0) {
          this.gwGroupNetworkMasks = masks;
          this.hasGroupNetworkMask = true;
          this.formGroup.get('useGroupNetworkMask')?.setValue(true);
          this.formGroup.get('groupNetworkMasks')?.setValue(this.gwGroupNetworkMasks);
        } else {
          this.gwGroupNetworkMasks = [];
          this.hasGroupNetworkMask = false;
          this.formGroup.get('useGroupNetworkMask')?.setValue(false);
          this.formGroup.get('groupNetworkMasks')?.setValue([]);
        }
      }
    );
  }

  createForm() {
    const subnetMaskValidators = [
      CdValidators.composeIf(
        {
          listenerMode: this.LISTENER_MODE.AUTO_FETCH,
          useGroupNetworkMask: false
        },
        [Validators.required, CdValidators.cidrNetwork()]
      )
    ];
    // Empty array is a valid value for Validators.required in some paths; require
    // at least one selected listener when Add manually is active.
    const requireListeners = CdValidators.custom(
      'required',
      (value: ListenerItem[] | null | undefined) => !value || value.length === 0
    );
    const listenersValidators = [
      CdValidators.composeIf({ listenerMode: this.LISTENER_MODE.MANUAL }, [requireListeners])
    ];

    if (this.listenersOnly) {
      this.listenerMode = this.LISTENER_MODE.MANUAL;
      this.formGroup = new CdFormGroup({
        listenerMode: new UntypedFormControl(this.LISTENER_MODE.MANUAL),
        useGroupNetworkMask: new UntypedFormControl(false),
        groupNetworkMasks: new UntypedFormControl([]),
        subnetMask: new UntypedFormControl('', subnetMaskValidators),
        listeners: new UntypedFormControl([], listenersValidators)
      });
    } else {
      this.formGroup = new CdFormGroup({
        nqn: new UntypedFormControl(this.DEFAULT_NQN, {
          validators: [
            this.customNQNValidator,
            Validators.required,
            CdValidators.custom(
              'maxLength',
              (nqnInput: string) => new TextEncoder().encode(nqnInput).length > 223
            )
          ],
          asyncValidators: [
            CdValidators.unique(
              this.nvmeofService.isSubsystemPresent,
              this.nvmeofService,
              null,
              null,
              this.group
            )
          ]
        }),
        listenerMode: new UntypedFormControl(this.LISTENER_MODE.AUTO_FETCH),
        useGroupNetworkMask: new UntypedFormControl(false),
        groupNetworkMasks: new UntypedFormControl([]),
        subnetMask: new UntypedFormControl('', subnetMaskValidators),
        listeners: new UntypedFormControl([], listenersValidators)
      });
    }

    this.formGroup.get('listenerMode').valueChanges.subscribe((mode: string) => {
      this.listenerMode = mode;
      this.formGroup.get('subnetMask')?.updateValueAndValidity();
    });

    this.formGroup.get('useGroupNetworkMask')?.valueChanges.subscribe(() => {
      this.formGroup.get('subnetMask')?.updateValueAndValidity();
    });
  }

  removeListener(index: number) {
    const listeners = this.formGroup.get('listeners').value;
    listeners.splice(index, 1);
    this.formGroup.get('listeners').setValue([...listeners]);
  }
}
