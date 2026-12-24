import { Component, inject, OnDestroy, OnInit, ChangeDetectionStrategy } from '@angular/core';
import { ActivatedRoute, ParamMap } from '@angular/router';
import { Subscription } from 'rxjs';
import { SidebarItem } from '~/app/shared/components/sidebar-layout/sidebar-layout.component';
import { SMB_CONTEXT } from '~/app/shared/constants/smb.constant';

@Component({
  selector: 'cd-smb-usersgroups-resource-sidebar',
  templateUrl: './smb-usersgroups-resource-sidebar.component.html',
  styleUrls: ['./smb-usersgroups-resource-sidebar.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class SmbUsersgroupsResourceSidebarComponent implements OnInit, OnDestroy {
  private sub = new Subscription();
  private readonly ctx = inject(SMB_CONTEXT);
  private readonly usersGroupsPath = `${this.ctx.basePath}/standalone`;
  usersGroupsIdRoute = '';
  standaloneName = '';
  sidebarItems: SidebarItem[] = [];

  constructor(private route: ActivatedRoute) {}

  ngOnInit() {
    this.sub.add(
      this.route.paramMap.subscribe((pm: ParamMap) => {
        this.usersGroupsIdRoute = pm.get('users_groups_id') ?? '';
        this.buildSidebarItems();
        this.loadTitle();
      })
    );
  }

  ngOnDestroy(): void {
    this.sub.unsubscribe();
  }

  private buildSidebarItems(): void {
    this.sidebarItems = [
      {
        label: $localize`Overview`,
        route: [`/${this.usersGroupsPath}`, this.usersGroupsIdRoute, 'overview'],
        routerLinkActiveOptions: { exact: true }
      }
    ];
  }

  private loadTitle(): void {
    this.standaloneName = this.usersGroupsIdRoute;
  }
}
