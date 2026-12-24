import { Component, OnInit, ViewChild, ChangeDetectionStrategy } from '@angular/core';
import {
  AbstractControl,
  AsyncValidatorFn,
  UntypedFormControl,
  ValidationErrors,
  Validators
} from '@angular/forms';
import { ActivatedRoute, Router } from '@angular/router';

import _ from 'lodash';
import { concat, forkJoin, Observable, of } from 'rxjs';
import {
  catchError,
  debounceTime,
  distinctUntilChanged,
  last,
  map,
  mergeMap,
  shareReplay
} from 'rxjs/operators';

import { RGW_USER_EXPORT_PATH, SUPPORTED_FSAL } from '~/app/ceph/nfs/models/nfs.fsal';
import { Directory, NfsService } from '~/app/shared/api/nfs.service';
import { RgwBucketService } from '~/app/shared/api/rgw-bucket.service';
import { RgwSiteService } from '~/app/shared/api/rgw-site.service';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { Icons } from '~/app/shared/enum/icons.enum';
import { CdForm } from '~/app/shared/forms/cd-form';
import { CdFormBuilder } from '~/app/shared/forms/cd-form-builder';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { CdValidators } from '~/app/shared/forms/cd-validators';
import { FinishedTask } from '~/app/shared/models/finished-task';
import { Permission } from '~/app/shared/models/permissions';
import { CdHttpErrorResponse } from '~/app/shared/services/api-interceptor.service';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { TaskWrapperService } from '~/app/shared/services/task-wrapper.service';
import { NfsFormClientComponent } from '../nfs-form-client/nfs-form-client.component';
import { getFsalFromRoute, getPathfromFsal } from '../utils';
import { CephfsSubvolumeService } from '~/app/shared/api/cephfs-subvolume.service';
import { CephfsSubvolumeGroupService } from '~/app/shared/api/cephfs-subvolume-group.service';
import { CephfsSubvolume } from '~/app/shared/models/cephfs-subvolume.model';
import { CephfsSubvolumeGroup } from '~/app/shared/models/cephfs-subvolume-group.model';
import { RgwUserService } from '~/app/shared/api/rgw-user.service';
import { RgwExportType } from '../nfs-list/nfs-list.component';
import { DEFAULT_SUBVOLUME_GROUP } from '~/app/shared/constants/cephfs.constant';
import { NFSCluster, NFSClusterOption, NfsClient, NfsFormModel } from '../models/nfs.model';
import { NfsRateLimitComponent } from '../nfs-rate-limit/nfs-rate-limit.component';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { NotificationService } from '~/app/shared/services/notification.service';
import { TaskManagerService } from '~/app/shared/services/task-manager.service';
import { NFSBwIopConfig, NfsType, RateLimitType } from '../models/nfs-cluster-config';

@Component({
  selector: 'cd-nfs-form',
  templateUrl: './nfs-form.component.html',
  styleUrls: ['./nfs-form.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class NfsFormComponent extends CdForm implements OnInit {
  @ViewChild('nfsClients', { static: true })
  nfsClients: NfsFormClientComponent;

  readonly routes = {
    RGW_BUCKET_CREATE: '/rgw/bucket/create'
  };

  @ViewChild(NfsRateLimitComponent, { static: false })
  nfsRateLimitComponent!: NfsRateLimitComponent;
  clients: NfsClient[] = [];

  permission: Permission;
  nfsForm: CdFormGroup;
  isEdit = false;

  cluster_id: string = null;
  export_id: string = null;

  allClusters: NFSClusterOption[] = null;
  icons = Icons;

  allFsNames: string[] = null;

  allRGWUsers: string[] = null;

  storageBackend: SUPPORTED_FSAL;
  storageBackendError: string = null;

  defaultAccessType = { RGW: 'RO' };
  nfsAccessType: { value: string; help: string }[] = [];
  nfsSquash: string[] = [];

  action: string;
  resource: string;
  nfsType = NfsType;
  allsubvolgrps: CephfsSubvolumeGroup[] = [];
  allsubvols: CephfsSubvolume[] = [];

  selectedFsName: string = '';
  selectedSubvolGroup: string = '';
  selectedSubvol: string = '';
  selectedClusterId: string = '';
  defaultSubVolGroup = DEFAULT_SUBVOLUME_GROUP;
  exportAllConfig: NFSBwIopConfig;
  clusterAllConfig: NFSBwIopConfig;

  pathDataSource = (text$: Observable<string>) => {
    return text$.pipe(
      debounceTime(200),
      distinctUntilChanged(),
      mergeMap((token: string) => this.getPathTypeahead(token)),
      map((val: string[]) => val)
    );
  };

  bucketDataSource = (text$: Observable<string>) => {
    return text$.pipe(
      debounceTime(200),
      distinctUntilChanged(),
      mergeMap((token: string) => this.getBucketTypeahead(token))
    );
  };

  constructor(
    private authStorageService: AuthStorageService,
    private nfsService: NfsService,
    private subvolService: CephfsSubvolumeService,
    private subvolgrpService: CephfsSubvolumeGroupService,
    private route: ActivatedRoute,
    private router: Router,
    private rgwBucketService: RgwBucketService,
    private rgwUserService: RgwUserService,
    private rgwSiteService: RgwSiteService,
    private formBuilder: CdFormBuilder,
    private taskWrapper: TaskWrapperService,
    private taskManagerService: TaskManagerService,
    public actionLabels: ActionLabelsI18n,
    private notificationService: NotificationService
  ) {
    super();
    this.permission = this.authStorageService.getPermissions().pool;
    this.resource = $localize`NFS share`;
    this.storageBackend = getFsalFromRoute(this.router.url);
  }

  ngOnInit() {
    this.nfsAccessType = this.nfsService.nfsAccessType;
    this.nfsSquash = Object.keys(this.nfsService.nfsSquash);
    this.createForm();

    const clusters$ = this.nfsService.listClusters(true) as Observable<NFSCluster[]>;
    const fsals$ =
      this.storageBackend === SUPPORTED_FSAL.RGW
        ? this.rgwSiteService.get('realms')
        : this.nfsService.filesystems();

    if (this.router.url.startsWith(`/${getPathfromFsal(this.storageBackend)}/nfs/edit`)) {
      this.isEdit = true;
    }

    if (this.isEdit) {
      this.action = this.actionLabels.EDIT;
      this.route.params.subscribe(
        (params: { cluster_id: string; export_id: string; rgw_export_type?: string }) => {
          this.cluster_id = decodeURIComponent(params.cluster_id);
          this.export_id = decodeURIComponent(params.export_id);
          if (params.rgw_export_type && this.storageBackend === SUPPORTED_FSAL.RGW) {
            this.nfsForm.get('rgw_export_type').setValue(params.rgw_export_type);
            if (params.rgw_export_type === RgwExportType.BUCKET) {
              this.setBucket();
            } else {
              this.setUsers();
            }
          }
          this.getData(
            clusters$,
            fsals$,
            this.nfsService.get(this.cluster_id, this.export_id),
            this.nfsService
              .getClusterBandwidthOpsConfig(this.cluster_id)
              .pipe(catchError(() => of(null)))
          );
        }
      );
      this.nfsForm.get('cluster_id').disable();
      this.nfsForm.get('fsal').disable();
      this.nfsForm.get('path').disable();
    } else {
      this.action = this.actionLabels.CREATE;
      this.route.params.subscribe(
        (params: {
          fs_name: string;
          subvolume_group: string;
          subvolume?: string;
          cluster_id?: string;
        }) => {
          this.selectedFsName = params.fs_name;
          this.selectedSubvolGroup = params.subvolume_group;
          if (params.subvolume) this.selectedSubvol = params.subvolume;
          if (params.cluster_id) {
            this.selectedClusterId = decodeURIComponent(params.cluster_id);
          }
        }
      );
      if (this.storageBackend === SUPPORTED_FSAL.RGW) {
        this.nfsForm.get('rgw_export_type').setValue(RgwExportType.BUCKET);
        this.setBucket();
      }
      this.getData(clusters$, fsals$);
    }
  }

  getData(
    clusters: Observable<NFSCluster[]>,
    fsals: Observable<any>,
    exportData: Observable<NfsFormModel | null> = of(null),
    clusterConfig: Observable<NFSBwIopConfig | null> = of(null)
  ) {
    forkJoin([clusters, fsals, exportData, clusterConfig]).subscribe(
      ([clusterList, fsalList, exportModel, qosConfig]) => {
        this.resolveClusters(clusterList);
        this.resolveFsals(fsalList);
        if (exportModel) {
          this.resolveModel(exportModel);
          if (exportModel.pseudo) {
            this.getExportData(exportModel.pseudo);
          }
        }
        if (qosConfig) {
          this.clusterAllConfig = qosConfig;
        }
        this.loadingReady();
      }
    );
  }

  getExportData(pseudoPath: string) {
    this.nfsService.getExportBandwidthOpsConfig(this.cluster_id, pseudoPath).subscribe((obj) => {
      this.exportAllConfig = obj;
    });
  }

  isSelectedClusterRdmaEnabled(): boolean {
    const clusterId = this.nfsForm?.get('cluster_id')?.value;
    return !!this.allClusters?.find((c: NFSClusterOption) => c.cluster_id === clusterId)
      ?.enable_rdma;
  }

  clusterChangeHandler() {
    this.nfsForm.get('transportRDMA').setValue(this.isSelectedClusterRdmaEnabled());
  }

  volumeChangeHandler() {
    this.isDefaultSubvolumeGroup();
  }

  async getSubVol(fsName?: string) {
    const fs_name = fsName ?? this.nfsForm.getRawValue()?.fsal?.fs_name;
    const subvolgrp = this.nfsForm.getValue('subvolume_group');

    if (!fs_name || !subvolgrp) {
      return;
    }

    if (!this.isEdit) {
      await this.setSubVolGrpPath();
    }

    (subvolgrp === this.defaultSubVolGroup
      ? this.subvolService.get(fs_name)
      : this.subvolService.get(fs_name, subvolgrp)
    ).subscribe((data: CephfsSubvolume[]) => {
      this.allsubvols = data;
    });
    this.setUpVolumeValidation();
  }

  getSubVolGrp(fs_name: string) {
    this.subvolgrpService.get(fs_name).subscribe((data: CephfsSubvolumeGroup[]) => {
      this.allsubvolgrps = data;
    });
  }

  setSubVolGrpPath(): Promise<void> {
    const fsName = this.nfsForm.getValue('fsal').fs_name;
    const subvolGroup = this.nfsForm.getValue('subvolume_group');

    return new Promise<void>((resolve, reject) => {
      if (subvolGroup === this.defaultSubVolGroup) {
        this.updatePath('/volumes/' + this.defaultSubVolGroup);
      } else if (subvolGroup !== '') {
        this.subvolgrpService
          .info(fsName, subvolGroup)
          .pipe(map((data) => data['path']))
          .subscribe(
            (path) => {
              this.updatePath(path);
              resolve();
            },
            (error) => reject(error)
          );
      } else {
        this.updatePath('');
        this.setUpVolumeValidation();
      }
      resolve();
    });
  }

  // Checking if subVolGroup is "_nogroup" and updating path to default as "/volumes/_nogroup else blank."
  isDefaultSubvolumeGroup() {
    const fsName = this.nfsForm.getValue('fsal').fs_name;
    this.getSubVolGrp(fsName);
    this.getSubVol();
    this.updatePath('/volumes/' + this.defaultSubVolGroup);
    this.setUpVolumeValidation();
  }

  setSubVolPath(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const subvol = this.nfsForm.getValue('subvolume');
      const subvolGroup = this.nfsForm.getValue('subvolume_group');
      const fs_name = this.nfsForm.getValue('fsal').fs_name;

      this.subvolService
        .info(fs_name, subvol, subvolGroup === this.defaultSubVolGroup ? '' : subvolGroup)
        .pipe(map((data) => data['path']))
        .subscribe(
          (path) => {
            this.updatePath(path);
            resolve();
          },
          (error) => reject(error)
        );
    });
  }

  setUpVolumeValidation() {
    const subvolumeGroup = this.nfsForm.get('subvolume_group').value;
    const subVolumeControl = this.nfsForm.get('subvolume');

    // SubVolume is required if SubVolume Group is "_nogroup".
    if (subvolumeGroup === DEFAULT_SUBVOLUME_GROUP) {
      subVolumeControl?.setValidators([Validators.required]);
    } else {
      subVolumeControl?.clearValidators();
    }
    subVolumeControl?.updateValueAndValidity();
  }

  updatePath(path: string) {
    this.nfsForm.patchValue({ path: path });
  }

  createForm() {
    this.nfsForm = new CdFormGroup({
      // Common fields
      cluster_id: new UntypedFormControl('', {
        validators: [Validators.required]
      }),
      path: new UntypedFormControl('', {
        validators: [
          Validators.required,
          CdValidators.custom('isIsolatedSlash', this.isolatedSlashCondition) // Path can never be single "/".
        ]
      }),
      protocolNfsv3: new UntypedFormControl(true, {
        validators: [
          CdValidators.requiredIf({ protocolNfsv4: false }, (value: boolean) => {
            return !value;
          })
        ]
      }),
      protocolNfsv4: new UntypedFormControl(true, {
        validators: [
          CdValidators.requiredIf({ protocolNfsv3: false }, (value: boolean) => {
            return !value;
          })
        ]
      }),
      pseudo: new UntypedFormControl('', {
        validators: [
          CdValidators.requiredIf({ protocolNfsv4: true, protocolNfsv3: true }),
          Validators.pattern('^/[^><|&()]*$')
        ]
      }),
      access_type: new UntypedFormControl('RW'),
      squash: new UntypedFormControl(this.nfsSquash[0]),
      transportUDP: new UntypedFormControl(true, {
        validators: [
          CdValidators.requiredIf(
            { transportTCP: false, transportRDMA: false },
            (value: boolean) => {
              return !value;
            }
          )
        ]
      }),
      transportTCP: new UntypedFormControl(true, {
        validators: [
          CdValidators.requiredIf(
            { transportUDP: false, transportRDMA: false },
            (value: boolean) => {
              return !value;
            }
          )
        ]
      }),
      transportRDMA: new UntypedFormControl(false),
      clients: this.formBuilder.array([]),
      security_label: new UntypedFormControl(false),

      // FSAL fields (common for RGW and CephFS)
      fsal: new CdFormGroup({
        name: new UntypedFormControl(this.storageBackend, {
          validators: [Validators.required]
        }),
        // RGW-specific field
        user_id: new UntypedFormControl('', {
          validators: [
            CdValidators.requiredIf({
              name: 'RGW'
            })
          ]
        }),
        // CephFS-specific field
        fs_name: new UntypedFormControl('', {
          validators: [
            CdValidators.requiredIf({
              name: 'CEPH'
            })
          ]
        })
      }),

      // CephFS-specific fields
      subvolume_group: new UntypedFormControl(this.defaultSubVolGroup),
      subvolume: new UntypedFormControl(''),
      sec_label_xattr: new UntypedFormControl(
        'security.selinux',
        CdValidators.requiredIf({ security_label: true, 'fsal.name': 'CEPH' })
      ),

      // RGW-specific fields
      rgw_export_type: new UntypedFormControl(
        null,
        CdValidators.requiredIf({
          'fsal.name': 'RGW'
        })
      )
    });
  }

  resolveModel(res: NfsFormModel) {
    if (res.fsal.name === 'CEPH') {
      res.sec_label_xattr = res.fsal.sec_label_xattr;
    }

    const protocols = res.protocols ?? [];
    const transports = res.transports ?? [];

    res.protocolNfsv4 = protocols.indexOf(4) !== -1;
    res.protocolNfsv3 = protocols.indexOf(3) !== -1;
    delete res.protocols;

    res.transportTCP = transports.indexOf('TCP') !== -1;
    res.transportUDP = transports.indexOf('UDP') !== -1;
    res.transportRDMA = transports.indexOf('RDMA') !== -1;
    delete res.transports;

    Object.entries(this.nfsService.nfsSquash).forEach(([key, value]) => {
      if (res.squash && value.includes(res.squash)) {
        res.squash = key;
      }
    });

    res.clients.forEach((client: NfsClient) => {
      const addresses = Array.isArray(client.addresses) ? client.addresses : [client.addresses];
      client.addresses = addresses.join(', ');
    });

    this.nfsForm.patchValue(res);
    this.setPathValidation();
    this.clients = res.clients;

    if (this.isEdit) {
      if (res?.fsal?.name === SUPPORTED_FSAL.CEPH && res?.path && res.fsal.fs_name) {
        this.getSubVolGrp(res.fsal.fs_name);
        this.resolveCephfsPath(res.path, res.fsal.fs_name);
      }
    }
  }

  // Setting up Subvolumegroup and Subvolume for CephFS paths on Edit.
  resolveCephfsPath(path: string, fsName: string) {
    if (!path?.startsWith('/volumes/')) return;

    const splitPath = path.split('/');
    const subvolumeGroup = splitPath[2] ?? null;
    const subvolume = splitPath[3] ?? null;

    this.nfsForm.patchValue({
      fsal: {
        ...this.nfsForm.getRawValue()?.fsal,
        fs_name: fsName
      },
      subvolume_group: subvolumeGroup,
      subvolume
    });
    this.setUpVolumeValidation();
    this.getSubVol(fsName);
  }

  resolveClusters(clusters: NFSCluster[]) {
    this.allClusters = clusters.map((cluster) => ({
      cluster_id: cluster.name,
      enable_rdma: cluster.enable_rdma ?? false
    }));
    if (!this.isEdit && this.allClusters.length > 0) {
      const preselected =
        this.selectedClusterId &&
        this.allClusters.find((c) => c.cluster_id === this.selectedClusterId);
      this.nfsForm
        .get('cluster_id')
        .setValue(preselected ? preselected.cluster_id : this.allClusters[0].cluster_id);
      this.registerClusterIdChange(this.nfsForm.getValue('cluster_id'));
    }
  }

  resolveFsals(res: string[]) {
    if (this.storageBackend === SUPPORTED_FSAL.RGW) {
      this.resolveRealms(res);
    } else {
      this.resolveFilesystems(res);
    }
    if (!this.isEdit && this.storageBackend === SUPPORTED_FSAL.RGW) {
      this.nfsForm.patchValue({
        path: '',
        access_type: this.defaultAccessType[SUPPORTED_FSAL.RGW]
      });
    }
  }

  resolveRouteParams() {
    if (!_.isEmpty(this.selectedFsName)) {
      this.nfsForm.patchValue({
        fsal: {
          fs_name: this.selectedFsName
        }
      });
      this.getSubVolGrp(this.selectedFsName);
    }
    if (!_.isEmpty(this.selectedSubvolGroup)) {
      this.nfsForm.patchValue({
        subvolume_group: this.selectedSubvolGroup
      });
      (this.selectedSubvolGroup === this.defaultSubVolGroup
        ? this.subvolService.get(this.selectedFsName)
        : this.subvolService.get(this.selectedFsName, this.selectedSubvolGroup)
      ).subscribe((data: CephfsSubvolume[]) => {
        this.allsubvols = data;
      });
    }
    if (!_.isEmpty(this.selectedSubvol)) {
      this.nfsForm.patchValue({
        subvolume: this.selectedSubvol
      });
      this.setSubVolPath();
    }
  }

  resolveFilesystems(filesystems: string[]) {
    this.allFsNames = filesystems;
    if (!this.isEdit) {
      this.resolveRouteParams();
    }
  }

  resolveRealms(realms: string[]) {
    if (realms.length !== 0) {
      this.rgwSiteService
        .isDefaultRealm()
        .pipe(
          mergeMap((isDefaultRealm) => {
            if (!isDefaultRealm) {
              throw new Error('Selected realm is not the default.');
            }
            return of(true);
          })
        )
        .subscribe({
          error: (error) => {
            const fsalDescr = this.nfsService.nfsFsal.find(
              (f) => f.value === this.storageBackend
            ).descr;
            this.storageBackendError = $localize`${fsalDescr} backend is not available. ${error}`;
          }
        });
    }
  }

  setUsers() {
    this.nfsForm.get('fsal.user_id').enable();
    this.nfsForm.get('path').setValue('');
    this.nfsForm.get('path').disable();
    this.rgwUserService.list().subscribe((users: string[]) => {
      this.allRGWUsers = users;
    });
  }

  setBucket() {
    this.nfsForm.get('path').enable();
    this.nfsForm.get('fsal.user_id').setValue('');
    this.nfsForm.get('fsal').disable();

    this.setPathValidation();
  }

  onExportTypeChange() {
    this.nfsForm.getValue('rgw_export_type') === RgwExportType.BUCKET
      ? this.setBucket()
      : this.setUsers();
  }

  accessTypeChangeHandler() {
    const name = this.nfsForm.getValue('name');
    const accessType = this.nfsForm.getValue('access_type');
    this.defaultAccessType[name] = accessType;
  }

  isolatedSlashCondition(value: string): boolean {
    return value === '/';
  }

  setPathValidation() {
    const path = this.nfsForm.get('path');
    if (this.storageBackend === SUPPORTED_FSAL.RGW) {
      path.setAsyncValidators([CdValidators.bucketExistence(true, this.rgwBucketService)]);
    } else {
      path.setAsyncValidators([this.pathExistence(true)]);
    }

    if (this.isEdit) {
      path.markAsDirty();
    }
  }

  getAccessTypeHelp(accessType: string): string {
    const accessTypeItem = this.nfsAccessType.find(
      (currentAccessTypeItem) => accessType === currentAccessTypeItem.value
    );
    return accessTypeItem?.help ?? '';
  }

  getId() {
    if (
      _.isString(this.nfsForm.getValue('cluster_id')) &&
      _.isString(this.nfsForm.getValue('path'))
    ) {
      return this.nfsForm.getValue('cluster_id') + ':' + this.nfsForm.getValue('path');
    }
    return '';
  }

  private getPathTypeahead(path: string) {
    if (!_.isString(path) || path === '/') {
      return of([]);
    }

    const fsName = this.nfsForm.getValue('fsal').fs_name;
    return this.nfsService.lsDir(fsName, path).pipe(
      map((result: Directory) =>
        result.paths.filter((dirName: string) => dirName.toLowerCase().includes(path)).slice(0, 15)
      ),
      catchError(() => of([$localize`Error while retrieving paths.`]))
    );
  }

  private getBucketTypeahead(path: string): Observable<string[]> {
    if (_.isString(path) && path !== '/' && path !== '') {
      return this.rgwBucketService.list().pipe(
        map((bucketList) =>
          bucketList
            .filter((bucketName: string) => bucketName.toLowerCase().includes(path))
            .slice(0, 15)
        ),
        catchError(() => of([$localize`Error while retrieving bucket names.`]))
      );
    } else {
      return of([]);
    }
  }
  childCompErrorHandler(control: CdFormGroup) {
    this.nfsForm.addControl('rateLimit', control);
  }

  submitAction() {
    const requestModel = this.buildRequest();
    const clusterId = requestModel.cluster_id;
    const pseudoPath = requestModel.pseudo;
    const bandwidth = this.nfsRateLimitComponent?.getRateLimitFormValue();
    const iops = this.nfsRateLimitComponent?.getRateLimitOpsFormValue();
    const task = this.isEdit
      ? new FinishedTask('nfs/edit', {
          cluster_id: this.cluster_id,
          export_id: _.parseInt(this.export_id)
        })
      : new FinishedTask('nfs/create', {
          path: requestModel.path,
          fsal: requestModel.fsal.name,
          cluster_id: requestModel.cluster_id
        });
    // shareReplay so we can read HTTP status; wrapper does not emit next.
    const call = (
      this.isEdit
        ? this.nfsService.update(this.cluster_id, _.parseInt(this.export_id), requestModel)
        : this.nfsService.create(requestModel)
    ).pipe(shareReplay(1));

    this.taskWrapper.wrapTaskAroundCall({ task, call }).subscribe({
      error: (errorResponse: CdHttpErrorResponse) => this.setFormErrors(errorResponse)
    });

    call.subscribe({
      next: (resp) => {
        if (resp?.status === 202) {
          this.taskManagerService.subscribe(task.name, task.metadata, (finished: FinishedTask) => {
            if (finished.success) {
              this.applyRateLimitsAfterExport(clusterId, pseudoPath, bandwidth, iops);
            } else {
              this.handleSubmitError();
            }
          });
        } else {
          this.applyRateLimitsAfterExport(clusterId, pseudoPath, bandwidth, iops);
        }
      },
      error: () => this.handleSubmitError()
    });
  }

  private applyRateLimitsAfterExport(
    clusterId: string,
    pseudoPath: string,
    bandwidth: NFSBwIopConfig,
    iops: NFSBwIopConfig
  ): void {
    const rateLimitCalls: Observable<unknown>[] = [];
    if (
      bandwidth &&
      ((bandwidth.enable_qos && this.clusterAllConfig?.enable_bw_control) ||
        (!bandwidth.enable_qos && this.exportAllConfig?.enable_bw_control))
    ) {
      rateLimitCalls.push(
        this.buildRateLimitCall(RateLimitType.Bandwidth, clusterId, pseudoPath, bandwidth)
      );
    }
    if (
      iops &&
      ((iops.enable_ops && this.clusterAllConfig?.enable_iops_control) ||
        (!iops.enable_ops && this.exportAllConfig?.enable_iops_control))
    ) {
      rateLimitCalls.push(this.buildRateLimitCall(RateLimitType.Iops, clusterId, pseudoPath, iops));
    }
    if (rateLimitCalls.length > 0) {
      concat(...rateLimitCalls)
        .pipe(last())
        .subscribe({
          error: () => {
            this.notificationService.show(
              NotificationType.error,
              $localize`Export saved, but some rate limit updates failed. Some changes may already be applied; reload the export before retrying.`
            );
            this.handleSubmitError();
          },
          complete: () => {
            this.handleSubmitComplete($localize`Update Rate Limit For Export`);
            this.navigateToClusterOverview(clusterId);
          }
        });
    } else {
      this.navigateToClusterOverview(clusterId);
    }
  }

  private navigateToClusterOverview(clusterId?: string): void {
    const id = clusterId || this.cluster_id || this.nfsForm.getValue('cluster_id');
    const base = `/${getPathfromFsal(this.storageBackend)}/nfs`;
    this.router.navigate(id ? [`${base}/cluster`, id] : [base]);
  }

  private buildRateLimitCall(
    type: RateLimitType,
    cluster_id: string,
    pseudo_path: string,
    rateLimit: NFSBwIopConfig
  ): Observable<unknown> {
    if (type === RateLimitType.Bandwidth) {
      const rateLimitObj: NFSBwIopConfig = {
        ...rateLimit,
        pseudo_path,
        disable_qos: !rateLimit.enable_qos,
        cluster_id
      };
      delete rateLimitObj.enable_qos;
      delete rateLimitObj.qos_type;
      return this.nfsService.enableQosForExports(rateLimitObj);
    } else {
      const rateLimitObj: NFSBwIopConfig = {
        ...rateLimit,
        pseudo_path,
        disable_ops: !rateLimit.enable_ops,
        cluster_id
      };
      delete rateLimitObj.enable_ops;
      delete rateLimitObj.qos_type;
      return this.nfsService.enableQosOpsForExports(rateLimitObj);
    }
  }

  private handleSubmitError() {
    this.nfsForm.setErrors({ cdSubmitButton: true });
  }

  private handleSubmitComplete(notificationTitle: string) {
    this.notificationService.show(NotificationType.success, notificationTitle);
  }

  private setFormErrors(errorResponse: CdHttpErrorResponse) {
    if (
      errorResponse.error.detail &&
      errorResponse.error.detail
        .toString()
        .includes(`Pseudo ${this.nfsForm.getValue('pseudo')} is already in use`)
    ) {
      this.nfsForm.get('pseudo').setErrors({ pseudoAlreadyExists: true });
    }
    this.nfsForm.setErrors({ cdSubmitButton: true });
  }

  private buildRequest(): NfsFormModel {
    const requestModel = _.cloneDeep(this.nfsForm.getRawValue()) as NfsFormModel;
    if (this.isEdit) {
      requestModel.export_id = _.parseInt(this.export_id);
      requestModel.path = this.nfsForm.get('path').value;
      if (requestModel.fsal.name === SUPPORTED_FSAL.RGW) {
        requestModel.fsal.user_id = this.nfsForm.getValue('fsal').user_id;
      }
    }

    if (requestModel.fsal.name === SUPPORTED_FSAL.RGW) {
      delete requestModel.fsal.fs_name;
      if (requestModel.rgw_export_type === 'bucket') {
        delete requestModel.fsal.user_id;
      } else {
        requestModel.path = RGW_USER_EXPORT_PATH;
      }
    } else {
      delete requestModel.fsal.user_id;
    }
    delete requestModel.rgw_export_type;
    delete requestModel.subvolume;
    delete requestModel.subvolume_group;

    requestModel.protocols = [];
    if (requestModel.protocolNfsv3) {
      requestModel.protocols.push(3);
    }
    if (requestModel.protocolNfsv4) {
      requestModel.protocols.push(4);
    }
    if (!requestModel.protocolNfsv3 && !requestModel.protocolNfsv4) {
      requestModel.pseudo = null;
    }
    delete requestModel.protocolNfsv3;
    delete requestModel.protocolNfsv4;

    requestModel.transports = [];
    if (requestModel.transportTCP) {
      requestModel.transports.push('TCP');
    }
    delete requestModel.transportTCP;
    if (requestModel.transportUDP) {
      requestModel.transports.push('UDP');
    }
    delete requestModel.transportUDP;
    if (requestModel.transportRDMA && this.isSelectedClusterRdmaEnabled()) {
      requestModel.transports.push('RDMA');
    }
    delete requestModel.transportRDMA;

    requestModel.clients.forEach((client: NfsClient) => {
      if (_.isString(client.addresses)) {
        client.addresses = _(client.addresses)
          .split(/[ ,]+/)
          .uniq()
          .filter((address) => address !== '')
          .value();
      } else {
        client.addresses = [];
      }

      if (!client.squash) {
        client.squash = requestModel.squash;
      }

      if (!client.access_type) {
        client.access_type = requestModel.access_type;
      }
    });

    if (requestModel.security_label === false || requestModel.fsal.name === 'RGW') {
      requestModel.fsal.sec_label_xattr = null;
    } else {
      requestModel.fsal.sec_label_xattr = requestModel.sec_label_xattr;
    }
    delete requestModel.sec_label_xattr;
    delete requestModel.rateLimit;
    return requestModel;
  }

  private pathExistence(requiredExistenceResult: boolean): AsyncValidatorFn {
    return (control: AbstractControl): Observable<ValidationErrors | null> => {
      if (control.pristine || !control.value) {
        return of({ required: true });
      }
      const fsName = this.nfsForm.getRawValue()?.fsal?.fs_name;
      return this.nfsService.lsDir(fsName, control.value).pipe(
        map((directory: Directory) =>
          directory.paths.includes(control.value) === requiredExistenceResult
            ? null
            : { pathNameNotAllowed: true }
        ),
        catchError(() => of({ pathNameNotAllowed: true }))
      );
    };
  }

  registerClusterIdChange(value: string) {
    this.clusterChangeHandler();
    this.nfsService.getClusterBandwidthOpsConfig(value).subscribe((clusterData: NFSBwIopConfig) => {
      this.clusterAllConfig = clusterData;
    });
  }
}
