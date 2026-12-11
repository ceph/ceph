import { Injectable, OnDestroy } from '@angular/core';
import { NavigationEnd, Router } from '@angular/router';
import { Subscription } from 'rxjs';
import { filter } from 'rxjs/operators';

import { CdTableColumnSelectedFilter } from '~/app/shared/models/cd-table-column-filter';

export interface ConfigurationListState {
  search: string;
  selectedFilters: CdTableColumnSelectedFilter;
  currentPage: number;
  pageLength: number;
  scrollY: number;
}

/**
 * Preserves the configuration table's search, filters, pagination, and scroll position
 * across navigation to/from configuration detail and edit routes.
 */
@Injectable({
  providedIn: 'root'
})
export class ConfigurationListStateService implements OnDestroy {
  private state: ConfigurationListState | null = null;
  private routerSubscription: Subscription;

  constructor(private router: Router) {
    this.routerSubscription = this.router.events
      .pipe(filter((event): event is NavigationEnd => event instanceof NavigationEnd))
      .subscribe((event) => {
        if (!event.urlAfterRedirects.startsWith('/configuration')) {
          this.clear();
        }
      });
  }

  ngOnDestroy(): void {
    this.routerSubscription.unsubscribe();
  }

  save(state: ConfigurationListState): void {
    this.state = {
      ...state,
      selectedFilters: { ...state.selectedFilters }
    };
  }

  get(): ConfigurationListState | null {
    return this.state;
  }

  clear(): void {
    this.state = null;
  }
}
