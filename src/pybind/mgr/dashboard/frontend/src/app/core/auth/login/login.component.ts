import { Component, OnInit } from '@angular/core';
import { ActivatedRoute, Router } from '@angular/router';

import _ from 'lodash';

import { AuthService } from '~/app/shared/api/auth.service';
import { Credentials } from '~/app/shared/models/credentials';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';
import { ModalService } from '~/app/shared/services/modal.service';

@Component({
  selector: 'cd-login',
  templateUrl: './login.component.html',
  styleUrls: ['./login.component.scss'],
  standalone: false
})
export class LoginComponent implements OnInit {
  model = new Credentials();
  isLoginActive = false;
  returnUrl: string;
  postInstalled = false;
  errorMessage = '';

  constructor(
    private authService: AuthService,
    private authStorageService: AuthStorageService,
    private modalService: ModalService,
    private route: ActivatedRoute,
    private router: Router
  ) {}

  ngOnInit() {
    if (this.authStorageService.isLoggedIn()) {
      this.router.navigate(['']);
    } else {
      // Make sure all open modal dialogs are closed. This might be
      // necessary when the logged in user is redirected to the login
      // page after a 401.
      this.modalService.dismissAll();

      let token: string = null;
      if (window.location.hash.indexOf('access_token=') !== -1) {
        token = window.location.hash.split('access_token=')[1];
        const uri = window.location.toString();
        window.history.replaceState({}, document.title, uri.split('?')[0]);
      }
      this.authService.check(token).subscribe((login: any) => {
        if (login.login_url) {
          this.postInstalled = login.cluster_status === 'POST_INSTALLED';
          if (login.login_url === '#/login') {
            this.isLoginActive = true;
          } else {
            window.location.replace(login.login_url);
          }
        } else {
          this.authStorageService.set(
            login.username,
            login.permissions,
            login.sso,
            login.pwdExpirationDate
          );
          this.router.navigate(['']);
        }
      });
    }
  }

  login() {
    this.errorMessage = '';
    localStorage.setItem('cluster_api_url', window.location.origin);
    this.authService.login(this.model).subscribe({
      next: () => {
        const permissions = this.authStorageService.getPermissions();
        const canSetupCluster = !this.postInstalled && permissions.configOpt?.update;
        const urlPath = canSetupCluster ? '/add-storage' : '/';
        let url = _.get(this.route.snapshot.queryParams, 'returnUrl', urlPath);
        if (canSetupCluster && this.route.snapshot.queryParams['returnUrl'] === '/overview') {
          url = '/add-storage';
        }
        if (url === '/add-storage') {
          this.router.navigate([url], { queryParams: { welcome: true } });
        } else {
          this.router.navigate([url]);
        }
      },
      error: (err) => {
        err.preventDefault();
        if (err.error?.code === 'account_locked') {
          this.errorMessage = $localize`Account locked due to too many failed login attempts. Please contact your administrator.`;
        } else {
          this.errorMessage = err.error?.detail || $localize`Invalid credentials`;
        }
        document.getElementById('username')?.focus();
      }
    });
  }
}
