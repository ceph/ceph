import {
  Component,
  OnDestroy,
  OnInit,
  ViewChild,
  ElementRef,
  ChangeDetectionStrategy
} from '@angular/core';
import { Router } from '@angular/router';

import * as _ from 'lodash';
import { Subscription } from 'rxjs';
import { MultiClusterService } from '~/app/shared/api/multi-cluster.service';
import { SettingsService } from '~/app/shared/api/settings.service';

import { MultiCluster } from '~/app/shared/models/multi-cluster';
import { Permissions } from '~/app/shared/models/permissions';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { CookiesService } from '~/app/shared/services/cookie.service';
import {
  FeatureTogglesMap$,
  FeatureTogglesService
} from '~/app/shared/services/feature-toggles.service';
import { NotificationService } from '~/app/shared/services/notification.service';
import { PrometheusAlertService } from '~/app/shared/services/prometheus-alert.service';
import { SummaryService } from '~/app/shared/services/summary.service';
import { USER } from '~/app/shared/constants/app.constants';
import { SMB_BASE_RGW } from '~/app/shared/constants/smb.constant';

@Component({
  selector: 'cd-navigation',
  templateUrl: './navigation.component.html',
  styleUrls: ['./navigation.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class NavigationComponent implements OnInit, OnDestroy {
  clusterDetails: any[] = [];
  readonly smbRgwRoute = `/${SMB_BASE_RGW}`;

  permissions: Permissions;
  enabledFeature$: FeatureTogglesMap$;
  clusterTokenStatus: object = {};
  summaryData: any;

  showMenuSidebar = true;

  simplebar = {
    autoHide: false
  };
  displayedSubMenu = {};
  @ViewChild('sidenavContainer') sidenavContainer: ElementRef;
  private subs = new Subscription();

  clustersMap: Map<string, any> = new Map<string, any>();
  selectedCluster: {
    name: string;
    cluster_alias: string;
    user: string;
    cluster_connection_status?: number;
  };
  currentClusterName: string;

  constructor(
    public notificationService: NotificationService,
    private authStorageService: AuthStorageService,
    private multiClusterService: MultiClusterService,
    private router: Router,
    private summaryService: SummaryService,
    private featureToggles: FeatureTogglesService,
    public prometheusAlertService: PrometheusAlertService,
    private cookieService: CookiesService,
    private settingsService: SettingsService
  ) {
    this.permissions = this.authStorageService.getPermissions();
    this.enabledFeature$ = this.featureToggles.get();
  }

  ngOnInit() {
    this.subs.add(
      this.multiClusterService.subscribe((resp: object) => {
        const clustersConfig = resp['config'];
        if (clustersConfig) {
          this.clustersMap.clear();
          Object.keys(clustersConfig).forEach((clusterKey: string) => {
            const clusterDetailsList = clustersConfig[clusterKey];
            clusterDetailsList.forEach((clusterDetails: MultiCluster) => {
              this.clustersMap.set(this.clusterKey(clusterDetails), clusterDetails);
              this.checkClusterConnectionStatus();
            });
          });
          this.selectedCluster =
            this.clustersMap.get(
              this.clusterKey({
                name: resp['current_name'],
                url: resp['current_url'],
                user: resp['current_user']
              })
            ) || {};
          this.currentClusterName = `${this.selectedCluster?.name} - ${this.selectedCluster?.cluster_alias} - ${this.selectedCluster?.user}`;
        }
      })
    );

    this.subs.add(
      this.summaryService.subscribe((summary) => {
        this.summaryData = summary;
      })
    );
    this.subs.add(
      this.multiClusterService.subscribeClusterTokenStatus((resp: object) => {
        this.clusterTokenStatus = resp;
        this.checkClusterConnectionStatus();
      })
    );
  }

  // Several clusters may share a URL and a user: the cluster (fsid) tells them apart
  private clusterKey(cluster: { name: string; url: string; user: string }) {
    return `${cluster.name}-${cluster.url}-${cluster.user}`;
  }

  checkClusterConnectionStatus() {
    this.clustersMap.forEach((clusterDetails, clusterName) => {
      const clusterTokenStatus =
        this.clusterTokenStatus[`${clusterDetails.name}-${clusterDetails.user}`];
      const connectionStatus = clusterTokenStatus ? clusterTokenStatus.status : 0;

      this.clustersMap.set(clusterName, {
        ...clusterDetails,
        cluster_connection_status: connectionStatus
      });

      if (clusterDetails.cluster_alias === 'local-cluster') {
        this.clustersMap.set(clusterName, {
          ...clusterDetails,
          cluster_connection_status: 0
        });
      }
    });
  }

  blockHealthColor() {
    if (this.summaryData && this.summaryData.rbd_mirroring) {
      if (this.summaryData.rbd_mirroring.errors > 0) {
        return { color: '#f4926c' };
      } else if (this.summaryData.rbd_mirroring.warnings > 0) {
        return { color: '#f0ad4e' };
      }
    }

    return undefined;
  }

  onMenuClick(event: MouseEvent) {
    const target = event.target;
    if (!(target instanceof HTMLElement)) return;
    const menuElement: Element = target.closest('cds-sidenav-menu');

    if (menuElement) {
      const clientViewBounding = menuElement.getBoundingClientRect();
      const isOutOfView =
        clientViewBounding.top < 0 || clientViewBounding.bottom > window.innerHeight;

      if (isOutOfView) {
        menuElement.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
      }
    }
  }

  toggleSubMenu(menu: string) {
    this.displayedSubMenu[menu] = !this.displayedSubMenu[menu];
  }

  onClusterSelection(value: object) {
    this.multiClusterService.setCluster(value).subscribe(
      (resp: any) => {
        if (value['cluster_alias'] === 'local-cluster') {
          localStorage.setItem('cluster_api_url', '');
        } else {
          localStorage.setItem('current_cluster_name', `${value['name']}-${value[USER]}`);
          localStorage.setItem('cluster_api_url', value['url']);
        }
        this.selectedCluster =
          this.clustersMap.get(
            this.clusterKey({ name: value['name'], url: value['url'], user: value[USER] })
          ) || {};
        const clustersConfig = resp['config'];
        if (clustersConfig && typeof clustersConfig === 'object') {
          Object.keys(clustersConfig).forEach((clusterKey: string) => {
            const clusterDetailsList = clustersConfig[clusterKey];

            clusterDetailsList.forEach((clusterDetails: any) => {
              const clusterName = clusterDetails['name'];
              const clusterToken = clusterDetails['token'];
              const clusterUser = clusterDetails[USER];

              if (
                clusterName === this.selectedCluster['name'] &&
                clusterUser === this.selectedCluster[USER] &&
                clusterDetails['cluster_alias'] !== 'local-cluster'
              ) {
                this.cookieService.setToken(`${clusterName}-${clusterUser}`, clusterToken);
              }
            });
          });
        }
      },
      () => {},
      () => {
        // force refresh grafana api url to get the correct url for the selected cluster
        this.settingsService.ifSettingConfigured(
          'api/grafana/url',
          () => {},
          () => {},
          true
        );
        const currentRoute = this.router.url.split('?')[0];
        this.multiClusterService.refreshMultiCluster(currentRoute);
      }
    );
  }

  onNotificationSelected(event) {
    event.stopPropagation();
    const currentState = this.notificationService.getPanelState();
    this.notificationService.setPanelState(!currentState);
  }

  trackByFn(item: any) {
    return item;
  }

  ngOnDestroy(): void {
    this.subs.unsubscribe();
  }
}
