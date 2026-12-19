import { Component, NgZone, OnInit } from '@angular/core';
import { Router } from '@angular/router';

import { NgbPopoverConfig, NgbTooltipConfig } from '@ng-bootstrap/ng-bootstrap';

declare global {
  interface Window {
    Cypress?: unknown;
    navigateByUrl?: (url: string) => Promise<boolean>;
  }
}

@Component({
  selector: 'cd-root',
  templateUrl: './app.component.html',
  styleUrls: ['./app.component.scss'],
  standalone: false
})
export class AppComponent implements OnInit {
  constructor(
    popoverConfig: NgbPopoverConfig,
    tooltipConfig: NgbTooltipConfig,
    private router: Router,
    private ngZone: NgZone
  ) {
    popoverConfig.autoClose = 'outside';
    popoverConfig.container = 'body';
    popoverConfig.placement = 'bottom';

    tooltipConfig.container = 'body';
  }

  ngOnInit(): void {
    // Expose in-app navigation for Cypress soft visits (no full page reload).
    if (window.Cypress) {
      window.navigateByUrl = (url: string) =>
        this.ngZone.run(() => this.router.navigateByUrl(url));
    }
  }
}
