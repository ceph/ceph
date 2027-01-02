import { Location } from '@angular/common';
import { HttpParams } from '@angular/common/http';
import {
  Component,
  EventEmitter,
  Input,
  OnInit,
  Output,
  ViewChild,
  ChangeDetectionStrategy
} from '@angular/core';
import { AbstractControl, UntypedFormControl, Validators } from '@angular/forms';
import { ActivatedRoute, Router } from '@angular/router';

import { NgbTypeahead } from '@ng-bootstrap/ng-bootstrap';
import { ListItem } from 'carbon-components-angular';
import _ from 'lodash';
import { forkJoin, Observable, Subject, Subscription } from 'rxjs';
import { distinctUntilChanged, filter, map } from 'rxjs/operators';
import { Pool } from '~/app/ceph/pool/pool';
import { CreateRgwServiceEntitiesComponent } from '~/app/ceph/rgw/create-rgw-service-entities/create-rgw-service-entities.component';
import { RgwRealm, RgwZonegroup, RgwZone, RgwEntities } from '~/app/ceph/rgw/models/rgw-multisite';

import { CephServiceService } from '~/app/shared/api/ceph-service.service';
import { HostService } from '~/app/shared/api/host.service';
import { PoolService } from '~/app/shared/api/pool.service';
import { RbdService } from '~/app/shared/api/rbd.service';
import { RgwMultisiteService } from '~/app/shared/api/rgw-multisite.service';
import { MgrModuleService } from '~/app/shared/api/mgr-module.service';
import { RgwRealmService } from '~/app/shared/api/rgw-realm.service';
import { RgwZoneService } from '~/app/shared/api/rgw-zone.service';
import { RgwZonegroupService } from '~/app/shared/api/rgw-zonegroup.service';
import {
  ActionLabelsI18n,
  TimerServiceInterval,
  URLVerbs,
  SSL_PROTOCOLS,
  SSL_CIPHERS
} from '~/app/shared/constants/app.constants';
import { CdForm } from '~/app/shared/forms/cd-form';
import { CdFormBuilder } from '~/app/shared/forms/cd-form-builder';
import { CdFormGroup } from '~/app/shared/forms/cd-form-group';
import { CdValidators } from '~/app/shared/forms/cd-validators';
import { FinishedTask } from '~/app/shared/models/finished-task';
import { Host } from '~/app/shared/models/host.interface';
import {
  CephServiceCertificate,
  CephServiceSpec,
  CertificateType,
  CertMode,
  QatOptions,
  QatSepcs
} from '~/app/shared/models/service.interface';
import { ModalCdsService } from '~/app/shared/services/modal-cds.service';
import { TaskWrapperService } from '~/app/shared/services/task-wrapper.service';
import { TimerService } from '~/app/shared/services/timer.service';

@Component({
  selector: 'cd-service-form',
  templateUrl: './service-form.component.html',
  styleUrls: ['./service-form.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class ServiceFormComponent extends CdForm implements OnInit {
  public sub = new Subscription();

  readonly CertificateType = CertificateType;
  readonly CertMode = CertMode;
  readonly MDS_SVC_ID_PATTERN = /^[a-zA-Z_.-][a-zA-Z0-9_.-]*$/;
  readonly SNMP_DESTINATION_PATTERN = /^[^\:]+:[0-9]/;
  readonly SNMP_ENGINE_ID_PATTERN = /^[0-9A-Fa-f]{10,64}/g;
  readonly INGRESS_SUPPORTED_SERVICE_TYPES = ['rgw', 'nfs'];
  readonly SMB_CONFIG_URI_PATTERN = /^(http:|https:|rados:|rados:mon-config-key:)/;
  readonly OAUTH2_ISSUER_URL_PATTERN =
    /^(https?:\/\/)?([a-zA-Z0-9-]+(\.[a-zA-Z0-9-]+)+)(:[0-9]{1,5})?(\/.*)?$/;
  readonly SSL_CIPHERS_PATTERN = /^[a-zA-Z0-9\-:]+$/;
  readonly DEFAULT_SSL_PROTOCOL_ITEM = [{ content: 'TLSv1.3', selected: true }];
  @ViewChild(NgbTypeahead, { static: false })
  typeahead: NgbTypeahead;

  @Input() hiddenServices: string[] = [];

  @Input() editing = false;

  @Input() serviceName: string;

  @Input() serviceType: string;

  @Output() serviceUpdated = new EventEmitter<void>();

  serviceForm: CdFormGroup;
  action: string;
  resource: string;
  submitAction: string;
  serviceTypes: string[] = [];
  serviceIds: string[] = [];
  selectedHosts: string[] = [];
  labels: string[];
  labelClick = new Subject<string>();
  labelFocus = new Subject<string>();
  pools: Array<Pool>;
  rbdPools: Array<Pool>;
  services: Array<CephServiceSpec> = [];
  pageURL: string;
  serviceList: CephServiceSpec[];
  multisiteInfo: object[] = [];
  defaultRealmId = '';
  defaultZonegroupId = '';
  defaultZoneId = '';
  realmList: RgwRealm[] = [];
  zonegroupList: RgwZonegroup[] = [];
  zoneList: RgwZone[] = [];
  filteredZonegroupList: RgwZonegroup[] = [];
  filteredZoneList: RgwZone[] = [];
  defaultZonegroup: RgwZonegroup;
  showRealmCreationForm = false;
  defaultsInfo: { defaultRealmName: string; defaultZonegroupName: string; defaultZoneName: string };
  realmNames: string[];
  zonegroupNames: string[];
  zoneNames: string[];
  smbFeaturesList = ['domain'];
  currentURL: string;
  port: number = 443;
  sslProtocolsItems: Array<ListItem> = Object.values(SSL_PROTOCOLS).map((protocol) => ({
    content: protocol,
    selected: true
  }));
  sslCiphersItems: Array<ListItem> = Object.values(SSL_CIPHERS).map((cipher) => ({
    content: cipher,
    selected: false
  }));
  showMgmtGatewayMessage: boolean = false;
  showCertSourceChangeWarning: boolean = false;
  showRgwRealmChangedInfo: boolean = false;
  rgwModuleEnabled = false;
  qatCompressionOptions = [
    { value: QatOptions.hw, label: 'Hardware' },
    { value: QatOptions.sw, label: 'Software' },
    { value: QatOptions.none, label: 'None' }
  ];
  open: boolean = false;
  hostsAndLabels$: Observable<{ hosts: { content: string }[]; labels: { content: string }[] }>;
  currentCertificate: CephServiceCertificate = null;
  currentSpecCertificateSource: string = null;
  // Holds the original service spec while editing, so that toggling `unmanaged`
  // preserves the existing spec instead of rebuilding (and stripping) it.
  originalServiceSpec: CephServiceSpec | null = null;

  constructor(
    public actionLabels: ActionLabelsI18n,
    private cephServiceService: CephServiceService,
    private formBuilder: CdFormBuilder,
    private hostService: HostService,
    private poolService: PoolService,
    private rbdService: RbdService,
    private router: Router,
    private taskWrapperService: TaskWrapperService,
    public timerService: TimerService,
    public timerServiceVariable: TimerServiceInterval,
    public rgwRealmService: RgwRealmService,
    public rgwZonegroupService: RgwZonegroupService,
    public rgwZoneService: RgwZoneService,
    public rgwMultisiteService: RgwMultisiteService,
    private mgrModuleService: MgrModuleService,
    private route: ActivatedRoute,
    public modalService: ModalCdsService,
    private location: Location
  ) {
    super();
    this.resource = $localize`service`;
    this.createForm();
  }

  createForm() {
    this.serviceForm = this.formBuilder.group({
      // Global
      service_type: [null, [Validators.required]],
      service_id: [
        null,
        [
          CdValidators.composeIf(
            {
              service_type: 'mds'
            },
            [
              Validators.required,
              CdValidators.custom('mdsPattern', (value: string) => {
                if (_.isEmpty(value)) {
                  return false;
                }
                return !this.MDS_SVC_ID_PATTERN.test(value);
              })
            ]
          ),
          CdValidators.requiredIf({
            service_type: 'nfs'
          }),
          CdValidators.requiredIf({
            service_type: 'iscsi'
          }),
          CdValidators.requiredIf({
            service_type: 'nvmeof'
          }),
          CdValidators.requiredIf({
            service_type: 'ingress'
          }),
          CdValidators.requiredIf({
            service_type: 'smb'
          }),
          CdValidators.composeIf(
            {
              service_type: 'rgw'
            },
            [Validators.required]
          ),
          CdValidators.custom('uniqueName', (service_id: string) => {
            return this.serviceIds && this.serviceIds.includes(service_id);
          })
        ]
      ],
      placement: ['hosts'],
      label: [
        null,
        [
          CdValidators.requiredIf({
            placement: 'label',
            unmanaged: false
          })
        ]
      ],
      hosts: [[]],
      count: [null, [CdValidators.number(false), Validators.min(1)]],
      unmanaged: [false],
      // iSCSI
      // NVMe/TCP
      pool: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'iscsi'
          })
        ]
      ],
      group: [
        'default',
        CdValidators.requiredIf({
          service_type: 'nvmeof'
        })
      ],
      enable_mtls: [false],
      root_ca_cert: [
        null,
        [
          CdValidators.composeIf(
            {
              service_type: 'nvmeof',
              enable_mtls: true,
              certificateType: CertificateType.external
            },
            [Validators.required]
          )
        ]
      ],
      client_cert: [
        null,
        [
          CdValidators.composeIf(
            {
              service_type: 'nvmeof',
              enable_mtls: true,
              certificateType: CertificateType.external
            },
            [Validators.required]
          )
        ]
      ],
      client_key: [
        null,
        [
          CdValidators.composeIf(
            {
              service_type: 'nvmeof',
              enable_mtls: true,
              certificateType: CertificateType.external
            },
            [Validators.required]
          )
        ]
      ],
      server_cert: [
        null,
        [
          CdValidators.composeIf(
            {
              service_type: 'nvmeof',
              enable_mtls: true,
              certificateType: CertificateType.external
            },
            [Validators.required]
          )
        ]
      ],
      server_key: [
        null,
        [
          CdValidators.composeIf(
            {
              service_type: 'nvmeof',
              enable_mtls: true,
              certificateType: CertificateType.external
            },
            [Validators.required]
          )
        ]
      ],
      // RGW
      rgw_frontend_port: [
        null,
        [CdValidators.number(false), Validators.min(1), Validators.max(65535)]
      ],
      rgw_frontend_http_port: [
        null,
        [CdValidators.number(false), Validators.min(1), Validators.max(65535)]
      ],
      metrics_push_enabled: [false],
      metrics_push_interval: [
        3600,
        [
          CdValidators.composeIf({ service_type: 'rgw', metrics_push_enabled: true }, [
            Validators.required,
            CdValidators.number(false),
            Validators.min(60)
          ])
        ]
      ],
      metrics_push_timeout: [
        300,
        [
          CdValidators.composeIf({ service_type: 'rgw', metrics_push_enabled: true }, [
            Validators.required,
            CdValidators.number(false),
            Validators.min(30)
          ])
        ]
      ],
      realm_name: [null],
      zonegroup_name: [null],
      zone_name: [null],
      qat: new CdFormGroup({
        compression: new UntypedFormControl(QatOptions.none)
      }),
      // iSCSI
      trusted_ip_list: [null],
      api_port: [null, [CdValidators.number(false), Validators.min(1), Validators.max(65535)]],
      api_user: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'iscsi',
            unmanaged: false
          })
        ]
      ],
      api_password: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'iscsi',
            unmanaged: false
          })
        ]
      ],
      // smb
      cluster_id: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'smb'
          })
        ]
      ],
      features: new CdFormGroup(
        this.smbFeaturesList.reduce((acc: object, e) => {
          acc[e] = new UntypedFormControl(false);
          return acc;
        }, {})
      ),
      config_uri: [
        null,
        [
          CdValidators.composeIf(
            {
              service_type: 'smb'
            },
            [
              Validators.required,
              CdValidators.custom('configUriPattern', (value: string) => {
                if (_.isEmpty(value)) {
                  return false;
                }
                return !this.SMB_CONFIG_URI_PATTERN.test(value);
              })
            ]
          )
        ]
      ],
      custom_dns: [null],
      join_sources: [null],
      user_sources: [null],
      include_ceph_users: [null],
      // Ingress
      backend_service: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'ingress'
          })
        ]
      ],
      virtual_ip: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'ingress'
          })
        ]
      ],
      frontend_port: [
        null,
        [
          CdValidators.number(false),
          CdValidators.requiredIf({
            service_type: 'ingress'
          }),
          Validators.min(1),
          Validators.max(65535)
        ]
      ],
      monitor_port: [
        null,
        [
          CdValidators.number(false),
          CdValidators.requiredIf({
            service_type: 'ingress'
          }),
          Validators.min(1),
          Validators.max(65535)
        ]
      ],
      virtual_interface_networks: [null],
      ssl_protocols: [this.DEFAULT_SSL_PROTOCOL_ITEM],
      ssl_ciphers: [
        null,
        [
          CdValidators.custom('invalidPattern', (ciphers: string) => {
            if (_.isEmpty(ciphers)) {
              return false;
            }
            return !this.SSL_CIPHERS_PATTERN.test(ciphers);
          })
        ]
      ],
      // RGW, Ingress & iSCSI
      ssl: [false],
      ssl_cert: [
        '',
        [
          CdValidators.composeIf(
            {
              service_type: 'rgw',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.pemCert()]
          ),
          CdValidators.composeIf(
            {
              service_type: 'iscsi',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.sslCert()]
          ),
          CdValidators.composeIf(
            {
              service_type: 'ingress',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.pemCert()]
          ),
          CdValidators.composeIf(
            {
              service_type: 'oauth2-proxy',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.sslCert()]
          ),
          CdValidators.composeIf(
            {
              service_type: 'mgmt-gateway',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.sslCert()]
          ),
          CdValidators.composeIf(
            {
              service_type: 'nfs',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.pemCert()]
          )
        ]
      ],
      ssl_key: [
        '',
        [
          CdValidators.composeIf(
            {
              service_type: 'iscsi',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.sslPrivKey()]
          ),
          CdValidators.composeIf(
            {
              service_type: 'oauth2-proxy',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.sslPrivKey()]
          ),
          CdValidators.composeIf(
            {
              service_type: 'mgmt-gateway',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.sslPrivKey()]
          ),
          CdValidators.composeIf(
            {
              service_type: 'nfs',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.sslPrivKey()]
          )
        ]
      ],
      certificateType: [CertificateType.internal],
      custom_sans: [null],
      listener_network_masks: [[], [CdValidators.cidrNetworkList()]],
      virtual_host_enabled: [false],
      zonegroup_hostnames: [null],
      wildcard_enabled: [true],
      ssl_ca_cert: [
        '',
        [
          CdValidators.composeIf(
            {
              service_type: 'nfs',
              unmanaged: false,
              ssl: true,
              certificateType: CertificateType.external
            },
            [Validators.required, CdValidators.pemCert()]
          )
        ]
      ],
      // mgmt-gateway
      enable_auth: [null],
      port: [443, [CdValidators.number(false)]],
      // snmp-gateway
      snmp_version: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'snmp-gateway'
          })
        ]
      ],
      snmp_destination: [
        null,
        {
          validators: [
            CdValidators.requiredIf({
              service_type: 'snmp-gateway'
            }),
            CdValidators.custom('snmpDestinationPattern', (value: string) => {
              if (_.isEmpty(value)) {
                return false;
              }
              return !this.SNMP_DESTINATION_PATTERN.test(value);
            })
          ]
        }
      ],
      engine_id: [
        null,
        [
          CdValidators.requiredIf({
            snmp_version: 'V3'
          }),
          CdValidators.custom('snmpEngineIdPattern', (value: string) => {
            if (_.isEmpty(value)) {
              return false;
            }
            return !this.SNMP_ENGINE_ID_PATTERN.test(value);
          })
        ]
      ],
      auth_protocol: [
        'SHA',
        [
          CdValidators.requiredIf({
            snmp_version: 'V3'
          })
        ]
      ],
      privacy_protocol: [null],
      snmp_community: [
        null,
        [
          CdValidators.requiredIf({
            snmp_version: 'V2c'
          })
        ]
      ],
      snmp_v3_auth_username: [
        null,
        [
          CdValidators.requiredIf({
            snmp_version: 'V3'
          })
        ]
      ],
      snmp_v3_auth_password: [
        null,
        [
          CdValidators.requiredIf({
            snmp_version: 'V3'
          })
        ]
      ],
      snmp_v3_priv_password: [
        null,
        [
          CdValidators.requiredIf({
            privacy_protocol: { op: '!empty' }
          })
        ]
      ],
      grafana_port: [null, [CdValidators.number(false)]],
      grafana_admin_password: [null],
      // oauth2-proxy
      provider_display_name: [
        'My OIDC provider',
        [
          CdValidators.requiredIf({
            service_type: 'oauth2-proxy'
          })
        ]
      ],
      client_id: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'oauth2-proxy'
          })
        ]
      ],
      client_secret: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'oauth2-proxy'
          })
        ]
      ],
      oidc_issuer_url: [
        null,
        [
          CdValidators.requiredIf({
            service_type: 'oauth2-proxy'
          }),
          CdValidators.custom('validUrl', (url: string) => {
            if (_.isEmpty(url)) {
              return false;
            }
            return !this.OAUTH2_ISSUER_URL_PATTERN.test(url);
          })
        ]
      ],
      https_address: [null, [CdValidators.oauthAddressTest()]],
      redirect_url: [null],
      scope: [null],
      email_domains: [null],
      allowlist_domains: [null],
      ssl_insecure_skip_verify: [false]
    });
    this.serviceForm.addValidators(
      CdValidators.doNotMatch(
        'rgw_frontend_port',
        'rgw_frontend_http_port',
        (form: AbstractControl) =>
          form.get('service_type')?.value === 'rgw' && !!form.get('ssl')?.value,
        443
      )
    );
  }

  resolveRoute() {
    if (this.router.url.includes('services/(modal:create')) {
      this.pageURL = 'services';
      this.route.params.subscribe((params: { type: string }) => {
        if (params?.type) {
          this.serviceType = params.type;
          this.serviceForm.get('service_type').setValue(this.serviceType);
        }
      });
    } else if (this.router.url.includes('services/(modal:edit')) {
      this.editing = true;
      this.pageURL = 'services';
      this.route.params.subscribe((params: { type: string; name: string }) => {
        this.serviceName = params.name;
        this.serviceType = params.type;
      });
    }
  }

  ngOnInit(): void {
    this.open = true;
    this.action = this.actionLabels.CREATE;
    this.submitAction = `${this.action} ${this.resource}`;
    this.resolveRoute();
    this.getRgwModuleStatus();
    this.mgrModuleService.updateCompleted$.subscribe(() => this.getRgwModuleStatus());

    this.cephServiceService
      .list(new HttpParams({ fromObject: { limit: -1, offset: 0 } }))
      .observable.subscribe((services: CephServiceSpec[]) => {
        this.serviceList = services;
        this.services = services.filter((service: any) =>
          this.INGRESS_SUPPORTED_SERVICE_TYPES.includes(service.service_type)
        );
      });

    this.cephServiceService.getKnownTypes().subscribe((resp: Array<string>) => {
      // Remove service types:
      // osd       - This is deployed a different way.
      // container - This should only be used in the CLI.
      // promtail  - This is deprecated and replaced by alloy.
      this.hiddenServices.push('osd', 'container', 'promtail');

      this.serviceTypes = _.difference(resp, this.hiddenServices).sort();
    });
    this.hostsAndLabels$ = forkJoin({
      hosts: this.hostService.getAllHosts(),
      labels: this.hostService.getLabels()
    }).pipe(
      map(({ hosts, labels }) => ({
        hosts: hosts.map((host: Host) => ({ content: host['hostname'] })),
        labels: labels.map((label: string) => ({ content: label }))
      }))
    );
    this.poolService.getList().subscribe((resp: Pool[]) => {
      this.pools = resp;
      this.rbdPools = this.pools.filter(this.rbdService.isRBDPool);
      if (!this.editing && this.serviceType) {
        this.onServiceTypeChange(this.serviceType);
      }
    });

    if (this.editing) {
      this.action = this.actionLabels.EDIT;
      this.submitAction = this.actionLabels.SAVE_CHANGES;
      this.disableForEditing(this.serviceType);
      this.cephServiceService
        .list(new HttpParams({ fromObject: { limit: -1, offset: 0 } }), this.serviceName)
        .observable.subscribe((response: CephServiceSpec[]) => {
          // Keep the original spec so that, on save, toggling `unmanaged`
          // preserves it as-is instead of rebuilding it from the form.
          this.originalServiceSpec = response[0];
          const formKeys = ['service_type', 'service_id', 'unmanaged'];
          formKeys.forEach((keys) => {
            this.serviceForm.get(keys).setValue(response[0][keys]);
          });
          // change is made because on editing mds service, a new service was created with mds.mds.service
          // For non-prefixed services (mgr, mon, etc.), if service_id is empty,
          // set it to the full service name
          if (!response[0]['service_id'] && !this.isPrefixedNamedService) {
            this.serviceForm.get('service_id').setValue(this.serviceName);
          }

          // Disable fields AFTER setting values to ensure the view updates properly
          this.disableForEditing(this.serviceType);
          if (response[0].certificate) {
            this.currentCertificate = response[0].certificate;
          }
          if (response[0].spec?.certificate_source) {
            this.currentSpecCertificateSource = response[0].spec.certificate_source;
          }
          // Always populate placement/count/hosts from the spec, even for
          // unmanaged services, so the values are shown if the user unticks
          // `unmanaged`.
          if (response[0]['placement']) {
            const placementKey = Object.keys(response[0]['placement'])[0];
            let placementValue: string;
            ['hosts', 'label'].indexOf(placementKey) >= 0
              ? (placementValue = placementKey)
              : (placementValue = 'hosts');
            this.serviceForm.get('placement').setValue(placementValue);
            this.serviceForm.get('count').setValue(response[0]['placement']['count']);
            if (placementValue === 'hosts' && response[0]?.placement?.hosts) {
              this.serviceForm.get('hosts').setValue(
                response[0].placement.hosts.map((host: string) => ({
                  content: host,
                  selected: true
                }))
              );
            } else if (placementValue === 'label' && response[0]?.placement?.label) {
              this.serviceForm
                .get('label')
                .setValue({ content: response[0].placement.label, selected: true });
            }
          }
          switch (this.serviceType) {
            case 'iscsi':
              const specKeys = ['pool', 'api_password', 'api_user', 'trusted_ip_list', 'api_port'];
              specKeys.forEach((key) => {
                this.serviceForm.get(key).setValue(response[0].spec[key]);
              });
              this.serviceForm.get('ssl').setValue(response[0].spec?.api_secure);
              if (response[0].spec?.api_secure) {
                this.serviceForm.get('ssl_cert').setValue(response[0].spec?.ssl_cert);
                this.serviceForm.get('ssl_key').setValue(response[0].spec?.ssl_key);
              }
              break;
            case 'nvmeof':
              this.serviceForm.get('group').setValue(response[0].spec.group);
              if (response[0].spec?.listener_network_masks) {
                this.serviceForm
                  .get('listener_network_masks')
                  .setValue(response[0].spec.listener_network_masks);
              }
              this.serviceForm.get('enable_mtls').setValue(response[0].spec?.enable_auth);
              if (response[0].spec?.enable_auth) {
                if (response[0].spec?.certificate_source !== 'cephadm-signed') {
                  this.serviceForm.get('certificateType').setValue(CertificateType.external);
                }
                if (response[0].spec?.['custom_sans']) {
                  this.serviceForm.get('custom_sans').setValue(response[0].spec['custom_sans']);
                }
                this.serviceForm.get('root_ca_cert').setValue(response[0].spec?.root_ca_cert);
                this.serviceForm.get('client_cert').setValue(response[0].spec?.client_cert);
                this.serviceForm.get('client_key').setValue(response[0].spec?.client_key);
                this.serviceForm.get('server_cert').setValue(response[0].spec?.server_cert);
                this.serviceForm.get('server_key').setValue(response[0].spec?.server_key);
              }
              break;
            case 'rgw':
              this.serviceForm
                .get('rgw_frontend_port')
                .setValue(response[0].spec?.rgw_frontend_port);
              this.serviceForm
                .get('rgw_frontend_http_port')
                .setValue(response[0].spec?.rgw_frontend_http_port);
              this.setRgwFields(
                response[0].spec?.rgw_realm,
                response[0].spec?.rgw_zonegroup,
                response[0].spec?.rgw_zone,
                response[0].spec?.qat
              );
              this.serviceForm.get('ssl').setValue(response[0].spec?.ssl);
              if (response[0].spec?.metrics_push_enabled) {
                this.serviceForm.get('metrics_push_enabled').setValue(true);
                this.serviceForm
                  .get('metrics_push_interval')
                  .setValue(response[0].spec?.metrics_push_interval ?? 3600);
                this.serviceForm
                  .get('metrics_push_timeout')
                  .setValue(response[0].spec?.metrics_push_timeout ?? 300);
              }
              if (response[0].spec?.zonegroup_hostnames?.length) {
                this.serviceForm
                  .get('zonegroup_hostnames')
                  .setValue(response[0].spec.zonegroup_hostnames);
                if (this.rgwModuleEnabled) {
                  this.serviceForm.get('virtual_host_enabled').setValue(true);
                }
              }
              this.serviceForm
                .get('wildcard_enabled')
                .setValue(response[0].spec?.wildcard_enabled ?? true);
              if (response[0].spec?.ssl) {
                // Special case for rgw: if certificate_source is not cephadm-signed, set certificateType to external
                if (response[0].spec?.certificate_source != 'cephadm-signed') {
                  this.serviceForm.get('certificateType').setValue(CertificateType.external);
                }
                let certValue = response[0].spec?.rgw_frontend_ssl_certificate || '';
                if (response[0].spec?.ssl_cert) {
                  certValue = response[0].spec.ssl_cert;
                  if (response[0].spec?.ssl_key) {
                    certValue = response[0].spec.ssl_cert + '\n' + response[0].spec.ssl_key;
                  }
                }
                this.serviceForm.get('ssl_cert').setValue(certValue);
                if (response[0].spec?.custom_sans) {
                  this.serviceForm.get('custom_sans').setValue(response[0].spec.custom_sans);
                }
              }
              break;
            case 'ingress':
              const ingressSpecKeys = [
                'backend_service',
                'virtual_ip',
                'frontend_port',
                'monitor_port',
                'virtual_interface_networks',
                'ssl'
              ];
              ingressSpecKeys.forEach((key) => {
                this.serviceForm.get(key).setValue(response[0].spec[key]);
              });
              if (response[0].spec?.ssl) {
                this.serviceForm.get('ssl_cert').setValue(response[0].spec?.ssl_cert);
                this.serviceForm.get('ssl_key').setValue(response[0].spec?.ssl_key);
              }
              break;
            case 'mgmt-gateway':
              let hrefSplitted = window.location.href.split(':');
              this.currentURL = hrefSplitted[0] + hrefSplitted[1];
              this.port = response[0].spec?.port;
              this.serviceForm.get('ssl').setValue(true);
              if (response[0].spec?.certificate_source !== 'cephadm-signed') {
                this.serviceForm.get('certificateType').setValue(CertificateType.external);
              }
              if (response[0].spec?.ssl_protocols) {
                let selectedValues: Array<ListItem> = [];
                for (const value of response[0].spec.ssl_protocols) {
                  selectedValues.push({ content: value, selected: true });
                }
                this.serviceForm.get('ssl_protocols').setValue(selectedValues);
              }
              if (response[0].spec?.ssl_ciphers) {
                this.serviceForm
                  .get('ssl_ciphers')
                  .setValue(response[0].spec?.ssl_ciphers.join(':'));
              }
              if (response[0].spec?.ssl_cert) {
                this.serviceForm.get('ssl_cert').setValue(response[0].spec.ssl_cert);
              }
              if (response[0].spec?.ssl_key) {
                this.serviceForm.get('ssl_key').setValue(response[0].spec.ssl_key);
              }
              if (response[0].spec?.enable_auth) {
                this.serviceForm.get('enable_auth').setValue(response[0].spec.enable_auth);
              }
              if (response[0].spec?.port) {
                this.serviceForm.get('port').setValue(response[0].spec.port);
              }
              break;
            case 'smb':
              const smbSpecKeys = [
                'cluster_id',
                'config_uri',
                'features',
                'join_sources',
                'user_sources',
                'custom_dns',
                'include_ceph_users'
              ];
              smbSpecKeys.forEach((key) => {
                if (key === 'features') {
                  if (response[0].spec?.features) {
                    response[0].spec.features.forEach((feature) => {
                      this.serviceForm.get(`features.${feature}`).setValue(true);
                    });
                  }
                } else {
                  this.serviceForm.get(key).setValue(response[0].spec[key]);
                }
              });
              break;
            case 'snmp-gateway':
              const snmpCommonSpecKeys = ['snmp_version', 'snmp_destination'];
              snmpCommonSpecKeys.forEach((key) => {
                this.serviceForm.get(key).setValue(response[0].spec[key]);
              });
              if (this.serviceForm.getValue('snmp_version') === 'V3') {
                const snmpV3SpecKeys = [
                  'engine_id',
                  'auth_protocol',
                  'privacy_protocol',
                  'snmp_v3_auth_username',
                  'snmp_v3_auth_password',
                  'snmp_v3_priv_password'
                ];
                snmpV3SpecKeys.forEach((key) => {
                  if (key !== null) {
                    if (
                      key === 'snmp_v3_auth_username' ||
                      key === 'snmp_v3_auth_password' ||
                      key === 'snmp_v3_priv_password'
                    ) {
                      this.serviceForm.get(key).setValue(response[0].spec['credentials'][key]);
                    } else {
                      this.serviceForm.get(key).setValue(response[0].spec[key]);
                    }
                  }
                });
              } else {
                this.serviceForm
                  .get('snmp_community')
                  .setValue(response[0].spec['credentials']['snmp_community']);
              }
              break;
            case 'grafana':
              this.serviceForm.get('grafana_port').setValue(response[0].spec.port);
              this.serviceForm
                .get('grafana_admin_password')
                .setValue(response[0].spec.initial_admin_password);
              break;
            case 'oauth2-proxy':
              const oauth2SpecKeys = [
                'https_address',
                'provider_display_name',
                'client_id',
                'client_secret',
                'oidc_issuer_url',
                'redirect_url',
                'scope',
                'email_domains',
                'allowlist_domains',
                'ssl_insecure_skip_verify'
              ];
              oauth2SpecKeys.forEach((key) => {
                this.serviceForm.get(key).setValue(response[0].spec[key]);
              });
              if (response[0].spec?.ssl) {
                this.serviceForm.get('ssl_cert').setValue(response[0].spec?.ssl_cert);
                this.serviceForm.get('ssl_key').setValue(response[0].spec?.ssl_key);
              }
              break;
            default:
              // No special handling needed for other service types (mds, nfs, etc.)
              // service_id is already correctly set from API response at line 749
              break;
          }
        });
    }
    this.detectChanges();
    this.updateRgwPlacementControlsState();
    this.updateGrafanaPasswordControlState();
  }

  detectChanges(): void {
    const service_type = this.serviceForm.get('service_type');
    if (service_type) {
      service_type.valueChanges.subscribe((value) => {
        if (value === 'mgmt-gateway') {
          const port = this.serviceForm.get('port');
          if (port) {
            port.valueChanges.subscribe((_) => {
              this.showMgmtGatewayMessage = true;
            });
          }
          const ssl_protocols = this.serviceForm.get('ssl_protocols');
          if (ssl_protocols) {
            ssl_protocols.valueChanges.subscribe((_) => {
              this.showMgmtGatewayMessage = true;
            });
          }
          const ssl_ciphers = this.serviceForm.get('ssl_ciphers');
          if (ssl_ciphers) {
            ssl_ciphers.valueChanges.subscribe((_) => {
              this.showMgmtGatewayMessage = true;
            });
          }
        }
      });
    }

    // The HTTP port only applies with SSL: drop it when SSL is switched off
    this.serviceForm.get('ssl')?.valueChanges.subscribe((ssl: boolean) => {
      if (!ssl) {
        this.serviceForm.get('rgw_frontend_http_port')?.setValue(null);
      }
    });
  }

  getDefaultsEntitiesForRgw(
    defaultRealmId: string,
    defaultZonegroupId: string,
    defaultZoneId: string
  ): { defaultRealmName: string; defaultZonegroupName: string; defaultZoneName: string } {
    const defaultRealm = this.realmList.find((x: { id: string }) => x.id === defaultRealmId);
    const defaultZonegroup = this.zonegroupList.find(
      (x: { id: string }) => x.id === defaultZonegroupId
    );
    const defaultZone = this.zoneList.find((x: { id: string }) => x.id === defaultZoneId);
    const defaultRealmName = defaultRealm !== undefined ? defaultRealm.name : null;
    const defaultZonegroupName = defaultZonegroup !== undefined ? defaultZonegroup.name : 'default';
    const defaultZoneName = defaultZone !== undefined ? defaultZone.name : 'default';
    if (defaultZonegroupName === 'default' && !this.zonegroupNames.includes(defaultZonegroupName)) {
      const defaultZonegroup = new RgwZonegroup();
      defaultZonegroup.name = 'default';
      this.zonegroupList.push(defaultZonegroup);
    }
    if (defaultZoneName === 'default' && !this.zoneNames.includes(defaultZoneName)) {
      const defaultZone = new RgwZone();
      defaultZone.name = 'default';
      this.zoneList.push(defaultZone);
    }
    return {
      defaultRealmName: defaultRealmName,
      defaultZonegroupName: defaultZonegroupName,
      defaultZoneName: defaultZoneName
    };
  }

  getDefaultPlacementCount(serviceType: string) {
    /**
     * `defaults` from src/pybind/mgr/cephadm/module.py
     */
    switch (serviceType) {
      case 'mon':
        this.serviceForm.get('count').setValue(5);
        break;
      case 'mgr':
      case 'mds':
      case 'rgw':
      case 'ingress':
      case 'rbd-mirror':
        this.serviceForm.get('count').setValue(2);
        break;
      case 'iscsi':
      case 'cephfs-mirror':
      case 'nfs':
      case 'grafana':
      case 'alertmanager':
      case 'prometheus':
      case 'loki':
      case 'container':
      case 'snmp-gateway':
      case 'elastic-serach':
      case 'jaeger':
      case 'smb':
      case 'oauth2-proxy':
      case 'mgmt-gateway':
        this.serviceForm.get('count').setValue(1);
        break;
      default:
        this.serviceForm.get('count').setValue(null);
    }
  }

  setRgwFields(realm_name?: string, zonegroup_name?: string, zone_name?: string, qat?: QatSepcs) {
    const observables = [
      this.rgwRealmService.getAllRealmsInfo(),
      this.rgwZonegroupService.getAllZonegroupsInfo(),
      this.rgwZoneService.getAllZonesInfo()
    ];
    this.sub = forkJoin(observables).subscribe(
      (multisiteInfo: [object, object, object]) => {
        this.multisiteInfo = multisiteInfo;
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
        this.realmNames = this.realmList.map((realm) => {
          return realm['name'];
        });
        this.zonegroupNames = this.zonegroupList.map((zonegroup) => {
          return zonegroup['name'];
        });
        this.zoneNames = this.zoneList.map((zone) => {
          return zone['name'];
        });
        this.defaultRealmId = multisiteInfo[0]['default_realm'];
        this.defaultZonegroupId = multisiteInfo[1]['default_zonegroup'];
        this.defaultZoneId = multisiteInfo[2]['default_zone'];
        this.defaultsInfo = this.getDefaultsEntitiesForRgw(
          this.defaultRealmId,
          this.defaultZonegroupId,
          this.defaultZoneId
        );
        if (!this.editing) {
          this.filteredZonegroupList = [...this.zonegroupList];
          this.filteredZoneList = [...this.zoneList];
          setTimeout(() => {
            this.rgwInitializing = true;
            this.serviceForm.get('realm_name').setValue(this.defaultsInfo['defaultRealmName']);
            this.serviceForm
              .get('zonegroup_name')
              .setValue(this.defaultsInfo['defaultZonegroupName']);
            this.serviceForm.get('zone_name').setValue(this.defaultsInfo['defaultZoneName']);
            this.rgwInitializing = false;
          });
        } else {
          if (realm_name && !this.realmNames.includes(realm_name)) {
            const realm = new RgwRealm();
            realm.name = realm_name;
            this.realmList.push(realm);
          }
          if (zonegroup_name && !this.zonegroupNames.includes(zonegroup_name)) {
            const zonegroup = new RgwZonegroup();
            zonegroup.name = zonegroup_name;
            this.zonegroupList.push(zonegroup);
          }
          if (zone_name && !this.zoneNames.includes(zone_name)) {
            const zone = new RgwZone();
            zone.name = zone_name;
            this.zoneList.push(zone);
          }
          if (zonegroup_name === undefined && zone_name === undefined) {
            zonegroup_name = 'default';
            zone_name = 'default';
          }
          this.originalRgwRealm = realm_name ?? null;
          this.originalRgwZonegroup = zonegroup_name ?? null;
          this.originalRgwZone = zone_name ?? null;
          this.filteredZonegroupList = realm_name
            ? this.zonegroupList.filter((zg) => {
                const realm = this.realmList.find((r) => r.name === realm_name);
                return realm ? zg.realm_id === realm.id : true;
              })
            : [...this.zonegroupList];
          const selectedZonegroup = this.zonegroupList.find((zg) => zg.name === zonegroup_name);
          this.filteredZoneList = selectedZonegroup?.zones?.length
            ? this.zoneList.filter((z) =>
                selectedZonegroup.zones.some((zgz) => zgz.name === z.name)
              )
            : [...this.zoneList];
          setTimeout(() => {
            this.rgwInitializing = true;
            this.serviceForm.get('realm_name').setValue(realm_name);
            this.serviceForm.get('zonegroup_name').setValue(zonegroup_name);
            this.serviceForm.get('zone_name').setValue(zone_name);
            this.rgwInitializing = false;
          });
        }
        if (qat) {
          this.serviceForm.get(`qat.compression`)?.setValue(qat['compression']);
        }
        if (this.realmList.length === 0) {
          this.showRealmCreationForm = true;
        } else {
          this.showRealmCreationForm = false;
        }
        this.updateRgwControlStates();
        this.subscribeToRgwSelectionChanges();
      },
      (_error) => {
        const defaultZone = new RgwZone();
        defaultZone.name = 'default';
        const defaultZonegroup = new RgwZonegroup();
        defaultZonegroup.name = 'default';
        this.zoneList.push(defaultZone);
        this.zonegroupList.push(defaultZonegroup);
        this.updateRgwControlStates();
      }
    );
  }

  private rgwSelectionSubscribed = false;
  private rgwInitializing = false;
  private originalRgwRealm: string | null = null;
  private originalRgwZonegroup: string | null = null;
  private originalRgwZone: string | null = null;

  private subscribeToRgwSelectionChanges(): void {
    if (this.rgwSelectionSubscribed) {
      return;
    }
    this.rgwSelectionSubscribed = true;

    this.serviceForm
      .get('realm_name')
      .valueChanges.pipe(distinctUntilChanged())
      .subscribe((realmName: string) => {
        const realm = this.realmList.find((r) => r.name === realmName);
        if (realm) {
          this.filteredZonegroupList = this.zonegroupList.filter((zg) => zg.realm_id === realm.id);
        } else {
          this.filteredZonegroupList = [...this.zonegroupList];
        }
        if (this.rgwInitializing) {
          return;
        }
        this.filteredZoneList = [];
        this.updateRgwControlStates();
        const firstZonegroup = this.filteredZonegroupList[0]?.name ?? null;
        setTimeout(() => {
          this.serviceForm.get('zonegroup_name').setValue(firstZonegroup);
          this.serviceForm.get('zone_name').setValue(null);
        });
      });

    this.serviceForm
      .get('zonegroup_name')
      .valueChanges.pipe(
        distinctUntilChanged(),
        filter((v) => !!v)
      )
      .subscribe((zonegroupName: string) => {
        const zonegroup = this.zonegroupList.find((zg) => zg.name === zonegroupName);
        if (zonegroup?.zones?.length) {
          this.filteredZoneList = this.zoneList.filter((z) =>
            zonegroup.zones.some((zgz) => zgz.name === z.name)
          );
        } else {
          this.filteredZoneList = [...this.zoneList];
        }
        this.updateRgwControlStates();
        // During initial population the caller's setTimeout sets zone_name explicitly.
        // For user-driven changes, auto-select the first available zone.
        if (!this.rgwInitializing) {
          const firstZone = this.filteredZoneList[0]?.name ?? null;
          setTimeout(() => {
            this.serviceForm.get('zone_name').setValue(firstZone);
          });
        }
      });

    // Re-evaluate the banner whenever zone_name settles on a value.
    this.serviceForm
      .get('zone_name')
      .valueChanges.pipe(distinctUntilChanged())
      .subscribe(() => {
        if (!this.rgwInitializing) {
          this.updateRgwRealmChangedInfo();
        }
      });
  }

  private updateRgwRealmChangedInfo(): void {
    const realm = this.serviceForm.get('realm_name').value;
    const zonegroup = this.serviceForm.get('zonegroup_name').value;
    const zone = this.serviceForm.get('zone_name').value;
    this.showRgwRealmChangedInfo =
      realm !== this.originalRgwRealm ||
      zonegroup !== this.originalRgwZonegroup ||
      zone !== this.originalRgwZone;
  }

  setNvmeServiceId() {
    const group = this.serviceForm.get('group').value;
    if (group) {
      this.serviceForm.get('service_id').setValue(group);
    } else {
      this.serviceForm.get('service_id').setValue(null);
    }
  }

  requiresServiceId(serviceType: string) {
    return ['mds', 'rgw', 'nfs', 'iscsi', 'nvmeof', 'smb', 'ingress'].includes(serviceType);
  }

  setServiceId(serviceType: string): void {
    const serviceIdCtrl = this.serviceForm.get('service_id');
    if (!this.requiresServiceId(serviceType)) {
      serviceIdCtrl.setValue(serviceType);
      serviceIdCtrl.disable({ emitEvent: false });
      return;
    }
    serviceIdCtrl.enable({ emitEvent: false });
    if (serviceType === 'nvmeof') {
      this.setNvmeServiceId();
    } else {
      serviceIdCtrl.setValue(null);
    }
  }

  onServiceTypeChange(selectedServiceType: string) {
    this.setServiceId(selectedServiceType);
    this.updateGrafanaPasswordControlState(selectedServiceType);

    this.serviceIds = this.serviceList
      ?.filter((service) => service['service_type'] === selectedServiceType)
      .map((service) => service['service_id']);

    this.getDefaultPlacementCount(selectedServiceType);

    if (selectedServiceType === 'nvmeof' && this.rbdPools?.length > 0) {
      this.serviceForm.get('pool').setValue(this.rbdPools[0].pool_name);
    }

    if (selectedServiceType === 'rgw') {
      this.setRgwFields();
    }
    if (selectedServiceType === 'mgmt-gateway') {
      let hrefSplitted = window.location.href.split(':');
      this.currentURL = hrefSplitted[0] + hrefSplitted[1];
      // mgmt-gateway is always SSL
      this.serviceForm.get('ssl').setValue(true);
      // mgmt-gateway lacks HA for now
      this.serviceForm.get('count').disable();
    } else {
      this.serviceForm.get('count').enable();
    }
  }

  private updateRgwPlacementControlsState(): void {
    this.toggleFormControlState('realm_name', this.realmList.length === 0);
    this.toggleFormControlState('zonegroup_name', this.zonegroupList.length === 0);
    this.toggleFormControlState('zone_name', this.zoneList.length === 0);
  }

  private updateGrafanaPasswordControlState(
    serviceType = this.serviceForm?.get('service_type')?.value
  ): void {
    this.toggleFormControlState(
      'grafana_admin_password',
      this.editing && serviceType === 'grafana'
    );
  }

  private toggleFormControlState(controlName: string, disabled: boolean): void {
    const control = this.serviceForm.get(controlName);
    if (!control) {
      return;
    }
    if (disabled && control.enabled) {
      control.disable({ emitEvent: false });
      return;
    }
    if (!disabled && control.disabled) {
      control.enable({ emitEvent: false });
    }
  }

  onPlacementChange(selected: string) {
    if (selected === 'label') {
      this.serviceForm.get('count').setValue(null);
    }
  }

  disableForEditing(serviceType: string) {
    const disableForEditKeys = ['service_type', 'service_id'];
    disableForEditKeys.forEach((key) => {
      this.serviceForm.get(key).disable();
    });
    switch (serviceType) {
      case 'ingress':
        this.serviceForm.get('backend_service').disable();
        break;
      case 'nvmeof':
        this.serviceForm.get('group').disable();
        break;
      case 'grafana':
        this.serviceForm.get('grafana_admin_password').disable();
        break;
    }
  }

  private updateRgwControlStates(): void {
    const realmControl = this.serviceForm.get('realm_name');
    const zonegroupControl = this.serviceForm.get('zonegroup_name');
    const zoneControl = this.serviceForm.get('zone_name');
    const virtualHostControl = this.serviceForm.get('virtual_host_enabled');

    if (this.realmList.length === 0) {
      realmControl.disable({ emitEvent: false });
      virtualHostControl.setValue(false, { emitEvent: false });
      virtualHostControl.disable({ emitEvent: false });
    } else {
      realmControl.enable({ emitEvent: false });
      if (this.rgwModuleEnabled) {
        virtualHostControl.enable({ emitEvent: false });
      }
    }

    if (this.filteredZonegroupList.length === 0) {
      zonegroupControl.disable({ emitEvent: false });
    } else {
      zonegroupControl.enable({ emitEvent: false });
    }

    if (this.filteredZoneList.length === 0) {
      zoneControl.disable({ emitEvent: false });
    } else {
      zoneControl.enable({ emitEvent: false });
    }
  }

  fileUpload(event: Set<Object>, controlName: string) {
    const file: File = event?.values()?.next()?.value?.file;
    const control: AbstractControl = this.serviceForm.get(controlName);

    if (file) {
      const reader = new FileReader();
      reader.addEventListener('load', (event: ProgressEvent<FileReader>) => {
        control.setValue(event.target.result);
        control.markAsDirty();
        control.markAsTouched();
        control.updateValueAndValidity();
      });
      reader.readAsText(file, 'utf8');
    } else {
      // Clicking the "X" on the uploaded file emits an empty event
      control.setValue('');
    }
  }

  onCertificateTypeChange(type: CertificateType) {
    this.serviceForm.get('certificateType').setValue(type);
    if (this.editing && this.currentCertificate?.has_certificate) {
      const originalSource =
        this.currentSpecCertificateSource === 'cephadm-signed'
          ? CertificateType.internal
          : CertificateType.external;
      this.showCertSourceChangeWarning = type !== originalSource;
    }
  }

  private getRgwModuleStatus(): void {
    this.rgwMultisiteService.getRgwModuleStatus().subscribe((enabled: boolean) => {
      this.rgwModuleEnabled = enabled;
      const virtualHostControl = this.serviceForm.get('virtual_host_enabled');
      if (enabled && this.realmList.length > 0) {
        virtualHostControl.enable({ emitEvent: false });
        if (this.serviceForm.get('zonegroup_hostnames').value?.length) {
          virtualHostControl.setValue(true, { emitEvent: false });
        }
      } else {
        virtualHostControl.setValue(false, { emitEvent: false });
        virtualHostControl.disable({ emitEvent: false });
      }
    });
  }

  enableRgwModule(): void {
    this.mgrModuleService.updateModuleState(
      'rgw',
      false,
      undefined,
      '',
      $localize`Enabled RGW Module`
    );
  }

  prePopulateId() {
    const control: AbstractControl = this.serviceForm.get('service_id');
    const backendService = this.serviceForm.getValue('backend_service');
    // Set Id as read-only
    control.reset({ value: backendService, disabled: true });
  }

  onSubmit() {
    const self = this;
    const values: object = this.serviceForm.getRawValue();
    const serviceType: string = values['service_type'];
    let taskUrl = `service/${URLVerbs.CREATE}`;
    if (this.editing) {
      taskUrl = `service/${URLVerbs.EDIT}`;
    }
    const serviceSpec: object = {
      service_type: serviceType,
      placement: {},
      unmanaged: values['unmanaged']
    };
    if (serviceType === 'rgw') {
      serviceSpec['rgw_realm'] = values['realm_name'] ? values['realm_name'] : null;
      serviceSpec['rgw_zonegroup'] =
        values['zonegroup_name'] !== 'default' ? values['zonegroup_name'] : null;
      serviceSpec['rgw_zone'] = values['zone_name'] !== 'default' ? values['zone_name'] : null;
      if (values['qat']['compression'] && values['qat']['compression'] != QatOptions.none) {
        serviceSpec['qat'] = values['qat'];
      } else if (values['qat']['compression'] == QatOptions.none) {
        delete serviceSpec['qat'];
      }
    }

    const serviceId: string = values['service_id'];
    let serviceName: string = serviceType;
    if (this.requiresServiceId(serviceType) && _.isString(serviceId) && !_.isEmpty(serviceId)) {
      serviceName = `${serviceType}.${serviceId}`;
      serviceSpec['service_id'] = serviceId;
    }

    // These services has some fields to be
    // filled out even if unmanaged is true
    switch (serviceType) {
      case 'ingress':
        serviceSpec['backend_service'] = values['backend_service'];
        serviceSpec['service_id'] = values['backend_service'];
        if (_.isNumber(values['frontend_port']) && values['frontend_port'] > 0) {
          serviceSpec['frontend_port'] = values['frontend_port'];
        }
        if (_.isString(values['virtual_ip']) && !_.isEmpty(values['virtual_ip'])) {
          serviceSpec['virtual_ip'] = values['virtual_ip'].trim();
        }
        if (_.isNumber(values['monitor_port']) && values['monitor_port'] > 0) {
          serviceSpec['monitor_port'] = values['monitor_port'];
        }
        break;

      case 'nvmeof':
        serviceSpec['group'] = values['group'];
        if (values['listener_network_masks']?.length > 0) {
          serviceSpec['listener_network_masks'] = values['listener_network_masks'];
        } else if (this.editing) {
          serviceSpec['listener_network_masks'] = null;
        }
        serviceSpec['enable_auth'] = values['enable_mtls'];
        if (values['enable_mtls']) {
          serviceSpec['ssl'] = true;
          serviceSpec['certificate_source'] =
            values['certificateType'] === CertificateType.internal ? 'cephadm-signed' : 'inline';
          if (values['certificateType'] === CertificateType.internal) {
            if (values['custom_sans']?.length > 0) {
              serviceSpec['custom_sans'] = values['custom_sans'];
            }
          }
          if (values['certificateType'] === CertificateType.external) {
            serviceSpec['pool'] = values['pool'];
            serviceSpec['service_id'] = `${values['pool']}.${values['group']}`;
            serviceSpec['root_ca_cert'] = values['root_ca_cert'];
            serviceSpec['client_cert'] = values['client_cert'];
            serviceSpec['client_key'] = values['client_key'];
            serviceSpec['server_cert'] = values['server_cert'];
            serviceSpec['server_key'] = values['server_key'];
          }
        }
        break;
      case 'iscsi':
        serviceSpec['pool'] = values['pool'];
        break;

      case 'smb':
        serviceSpec['cluster_id'] = values['cluster_id']?.trim();
        serviceSpec['config_uri'] = values['config_uri']?.trim();
        for (const feature in values['features']) {
          if (values['features'][feature]) {
            (serviceSpec['features'] = serviceSpec['features'] || []).push(feature);
          }
        }
        serviceSpec['custom_dns'] = values['custom_dns']?.map((customDns: string) => {
          return customDns.trim();
        });
        if (values['join_sources']) {
          serviceSpec['join_sources'] = values['join_sources']?.map((joinSource: string) => {
            return joinSource.trim();
          });
        }
        if (values['user_sources']) {
          serviceSpec['user_sources'] = values['user_sources']?.map((userSource: string) => {
            return userSource.trim();
          });
        }
        if (values['include_ceph_users']) {
          serviceSpec['include_ceph_users'] = values['include_ceph_users']?.map(
            (includeCephUser: string) => {
              return includeCephUser.trim();
            }
          );
        }
        break;

      case 'snmp-gateway':
        serviceSpec['credentials'] = {};
        serviceSpec['snmp_version'] = values['snmp_version'];
        serviceSpec['snmp_destination'] = values['snmp_destination'];
        if (values['snmp_version'] === 'V3') {
          serviceSpec['engine_id'] = values['engine_id'];
          serviceSpec['auth_protocol'] = values['auth_protocol'];
          serviceSpec['credentials']['snmp_v3_auth_username'] = values['snmp_v3_auth_username'];
          serviceSpec['credentials']['snmp_v3_auth_password'] = values['snmp_v3_auth_password'];
          if (values['privacy_protocol'] !== null) {
            serviceSpec['privacy_protocol'] = values['privacy_protocol'];
            serviceSpec['credentials']['snmp_v3_priv_password'] = values['snmp_v3_priv_password'];
          }
        } else {
          serviceSpec['credentials']['snmp_community'] = values['snmp_community'];
        }
        break;
    }

    if (!values['unmanaged']) {
      switch (values['placement']) {
        case 'hosts':
          if (values['hosts'].length > 0) {
            serviceSpec['placement']['hosts'] = values['hosts']
              .filter((host: { content: string; selected: boolean }) => host.selected)
              .map((host: { content: string }) => host.content);
          }
          break;
        case 'label':
          if (!_.isEmpty(values['label'])) {
            serviceSpec['placement']['label'] = values['label']?.content;
          }
          break;
      }
      if (_.isNumber(values['count']) && values['count'] > 0) {
        serviceSpec['placement']['count'] = values['count'];
      }
      switch (serviceType) {
        case 'rgw':
          if (_.isNumber(values['rgw_frontend_port']) && values['rgw_frontend_port'] > 0) {
            serviceSpec['rgw_frontend_port'] = values['rgw_frontend_port'];
          }
          if (
            values['ssl'] &&
            _.isNumber(values['rgw_frontend_http_port']) &&
            values['rgw_frontend_http_port'] > 0
          ) {
            serviceSpec['rgw_frontend_http_port'] = values['rgw_frontend_http_port'];
          }
          serviceSpec['ssl'] = values['ssl'];
          if (values['metrics_push_enabled']) {
            serviceSpec['metrics_push_enabled'] = true;
            serviceSpec['metrics_push_interval'] = values['metrics_push_interval'];
            serviceSpec['metrics_push_timeout'] = values['metrics_push_timeout'];
          }
          if (values['virtual_host_enabled'] && values['zonegroup_hostnames']?.length > 0) {
            serviceSpec['zonegroup_hostnames'] = values['zonegroup_hostnames'];
          }
          if (values['ssl']) {
            this.applySslCertificateConfig(serviceSpec, values, {
              sslCertField: 'rgw_frontend_ssl_certificate',
              includeSslKey: false
            });
            if (
              values['certificateType'] === CertificateType.internal &&
              values['virtual_host_enabled'] &&
              values['zonegroup_hostnames']?.length > 0
            ) {
              serviceSpec['wildcard_enabled'] = values['wildcard_enabled'];
            }
          }
          break;
        case 'iscsi':
          if (values['trusted_ip_list']) {
            serviceSpec['trusted_ip_list'] = values['trusted_ip_list']?.map((trustedIp: string) => {
              return trustedIp.trim();
            });
          }
          if (_.isNumber(values['api_port']) && values['api_port'] > 0) {
            serviceSpec['api_port'] = values['api_port'];
          }
          serviceSpec['api_user'] = values['api_user'];
          serviceSpec['api_password'] = values['api_password'];
          serviceSpec['api_secure'] = values['ssl'];
          if (values['ssl']) {
            this.applySslCertificateConfig(serviceSpec, values);
          }
          break;
        case 'ingress':
          serviceSpec['ssl'] = values['ssl'];
          if (values['ssl']) {
            this.applySslCertificateConfig(serviceSpec, values);
          }
          if (values['virtual_interface_networks']) {
            serviceSpec['virtual_interface_networks'] = values['virtual_interface_networks']
              ?.split(',')
              .map((virtualInterfaceNetwork: string) => {
                return virtualInterfaceNetwork.trim();
              });
          }
          break;
        case 'mgmt-gateway':
          serviceSpec['ssl_cert'] = values['ssl_cert']?.trim();
          serviceSpec['ssl_key'] = values['ssl_key']?.trim();
          serviceSpec['enable_auth'] = values['enable_auth'];
          serviceSpec['port'] = values['port'];
          if ([443, 80].includes(values['port'])) {
            // omit port default values due to issues with redirect_url on the backend
            delete serviceSpec['port'];
          }
          serviceSpec['ssl_protocols'] = [];
          if (values['ssl_protocols'] != this.DEFAULT_SSL_PROTOCOL_ITEM) {
            for (const key of Object.keys(values['ssl_protocols'])) {
              serviceSpec['ssl_protocols'].push(values['ssl_protocols'][key]['content']);
            }
          }
          serviceSpec['ssl_ciphers'] = values['ssl_ciphers']?.trim().split(':');
          break;
        case 'grafana':
          serviceSpec['port'] = values['grafana_port'];
          serviceSpec['initial_admin_password'] = values['grafana_admin_password'];
          break;
        case 'oauth2-proxy':
          serviceSpec['provider_display_name'] = values['provider_display_name']?.trim();
          serviceSpec['client_id'] = values['client_id']?.trim();
          serviceSpec['client_secret'] = values['client_secret']?.trim();
          serviceSpec['oidc_issuer_url'] = values['oidc_issuer_url']?.trim();
          serviceSpec['https_address'] = values['https_address']?.trim();
          serviceSpec['redirect_url'] = values['redirect_url']?.trim();
          serviceSpec['scope'] = values['scope']?.join(' ');
          if (values['email_domains']) {
            serviceSpec['email_domains'] = values['email_domains']?.map((emailDomain: string) => {
              return emailDomain.trim();
            });
          }
          if (values['allowlist_domains']) {
            serviceSpec['allowlist_domains'] = values['allowlist_domains']?.map(
              (allowlistDomain: string) => {
                return allowlistDomain.trim();
              }
            );
          }
          serviceSpec['ssl_insecure_skip_verify'] = values['ssl_insecure_skip_verify'];
          if (values['ssl']) {
            this.applySslCertificateConfig(serviceSpec, values);
          }
          break;
        case 'nfs':
          if (values['ssl']) {
            serviceSpec['ssl'] = values['ssl'];
            this.applySslCertificateConfig(serviceSpec, values, { includeCaCert: true });
          }
          break;
      }
    }
    // When editing an unmanaged service, don't rebuild (and strip) the spec from
    // the form. Preserve the existing spec, flip `unmanaged` to true, and merge
    // back only the values the user can still edit while unmanaged, so that
    // pausing management keeps the rest of the service's yml spec intact.
    let specToSubmit: object = serviceSpec;
    if (this.editing && values['unmanaged'] && this.originalServiceSpec) {
      // These keys are returned by the list API but are not part of the service
      // spec accepted by the orchestrator, so omit them (non-mutating copy).
      const preservedSpec: Record<string, any> = _.omit(_.cloneDeep(this.originalServiceSpec), [
        'status',
        'events',
        'certificate'
      ]);
      preservedSpec['unmanaged'] = true;
      // The service-specific fields built above (before the `if (!unmanaged)`
      // block) remain editable while unmanaged. Merge them into the preserved
      // spec's nested `spec` so those edits aren't discarded. Placement is always
      // taken from the original spec: its form fields are hidden while unmanaged,
      // so any placement edits are intentionally dropped, as are fields not
      // represented by the form.
      const baseKeys = ['service_type', 'service_id', 'service_name', 'placement', 'unmanaged'];
      const editedSpecFields = _.omit(serviceSpec, baseKeys);
      if (!_.isEmpty(editedSpecFields)) {
        preservedSpec['spec'] = { ...(preservedSpec['spec'] || {}), ...editedSpecFields };
      }
      // SNMP V3 omits `privacy_protocol` from the form spec when privacy is
      // cleared. The merge above would otherwise retain the original protocol
      // while the (replaced) credentials no longer carry snmp_v3_priv_password,
      // which fails SNMPGatewaySpec.validate(). Drop the stale protocol so the
      // clearing is honoured.
      if (
        this.serviceType === 'snmp-gateway' &&
        values['privacy_protocol'] === null &&
        preservedSpec['spec']
      ) {
        delete preservedSpec['spec']['privacy_protocol'];
      }
      specToSubmit = preservedSpec;
    }

    const apiCall$ = this.editing
      ? this.cephServiceService.update(specToSubmit)
      : this.cephServiceService.create(specToSubmit);

    this.taskWrapperService
      .wrapTaskAroundCall({
        task: new FinishedTask(taskUrl, {
          service_name: serviceName
        }),
        call: apiCall$
      })
      .subscribe({
        error() {
          self.serviceForm.setErrors({ cdSubmitButton: true });
        },
        complete: () => {
          this.serviceUpdated.emit();
          this.closeModal();
        }
      });
  }

  clearValidations() {
    const snmpVersion = this.serviceForm.getValue('snmp_version');
    const privacyProtocol = this.serviceForm.getValue('privacy_protocol');
    if (snmpVersion === 'V3') {
      this.serviceForm.get('snmp_community').clearValidators();
    } else {
      this.serviceForm.get('engine_id').clearValidators();
      this.serviceForm.get('auth_protocol').clearValidators();
      this.serviceForm.get('privacy_protocol').clearValidators();
      this.serviceForm.get('snmp_v3_auth_username').clearValidators();
      this.serviceForm.get('snmp_v3_auth_password').clearValidators();
    }
    if (privacyProtocol === null) {
      this.serviceForm.get('snmp_v3_priv_password').clearValidators();
    }
  }

  createMultisiteSetup() {
    const modalRef = this.modalService.show(CreateRgwServiceEntitiesComponent);
    const modalComponent = modalRef as CreateRgwServiceEntitiesComponent;
    modalComponent.submitAction.subscribe((item: RgwEntities) => {
      this.setRgwFields(item.realm_name, item.zonegroup_name, item.zone_name);
    });
  }

  multiSelector(event: any) {
    this.selectedHosts = event.map((host: any) => host.content);
  }

  get isPrefixedNamedService(): boolean {
    return this.requiresServiceId(this.serviceForm.controls.service_type?.value);
  }

  get showExternalSslCert(): boolean {
    const serviceType = this.serviceForm.controls.service_type?.value;
    const isExternalCert =
      this.serviceForm.controls.certificateType?.value === CertificateType.external;
    const isSslEnabled = this.serviceForm.controls.ssl?.value;

    if (serviceType === 'mgmt-gateway') {
      return isExternalCert;
    }

    const sslCertServices = ['rgw', 'ingress', 'iscsi', 'grafana', 'oauth2-proxy', 'nfs'];
    return isSslEnabled && isExternalCert && sslCertServices.includes(serviceType);
  }

  get showExternalSslKey(): boolean {
    const serviceType = this.serviceForm.controls.service_type?.value;
    const isExternalCert =
      this.serviceForm.controls.certificateType?.value === CertificateType.external;
    const isSslEnabled = this.serviceForm.controls.ssl?.value;

    const sslKeyServices = ['iscsi', 'grafana', 'oauth2-proxy', 'nfs', 'mgmt-gateway'];
    return isSslEnabled && isExternalCert && sslKeyServices.includes(serviceType);
  }

  closeModal(): void {
    if (this.pageURL === 'services') {
      this.location.back();
    } else {
      this.open = false;
      this.modalService.dismissAll();
    }
  }

  applySslCertificateConfig(
    serviceSpec: object,
    values: object,
    options: {
      sslCertField?: string;
      sslKeyField?: string;
      includeSslKey?: boolean;
      includeCaCert?: boolean;
    } = {}
  ): void {
    const {
      sslCertField = 'ssl_cert',
      sslKeyField = 'ssl_key',
      includeSslKey = true,
      includeCaCert = false
    } = options;

    serviceSpec['certificate_source'] =
      values['certificateType'] === CertificateType.internal ? 'cephadm-signed' : 'inline';

    if (
      values['certificateType'] === CertificateType.internal &&
      values['custom_sans']?.length > 0
    ) {
      serviceSpec['custom_sans'] = values['custom_sans'];
    }

    if (values['certificateType'] === CertificateType.external) {
      serviceSpec[sslCertField] = values['ssl_cert']?.trim();
      if (includeSslKey) {
        serviceSpec[sslKeyField] = values['ssl_key']?.trim();
      }
      if (includeCaCert) {
        serviceSpec['ssl_ca_cert'] = values['ssl_ca_cert']?.trim();
      }
    }
  }
}
