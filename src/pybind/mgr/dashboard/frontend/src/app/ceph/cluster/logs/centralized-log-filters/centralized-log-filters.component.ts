import { Component, EventEmitter, Input, Output, ViewEncapsulation } from '@angular/core';

import { ComboBoxModule } from 'carbon-components-angular';

import { DirectivesModule } from '~/app/shared/directives/directives.module';
import { CentralizedLogFilterItem } from '../centralized-log.model';

/** Carbon ComboBox may emit a single item or an array of items. */
type ComboBoxSelectedEvent = CentralizedLogFilterItem | CentralizedLogFilterItem[];

@Component({
  selector: 'cd-centralized-log-filters',
  standalone: true,
  imports: [ComboBoxModule, DirectivesModule],
  templateUrl: './centralized-log-filters.component.html',
  styleUrl: './centralized-log-filters.component.scss',
  encapsulation: ViewEncapsulation.None
})
export class CentralizedLogFiltersComponent {
  @Input() componentItems: CentralizedLogFilterItem[] = [];
  @Input() serviceInstanceItems: CentralizedLogFilterItem[] = [];
  @Input() levelItems: CentralizedLogFilterItem[] = [];

  /**
   * Remount key for the service-instance ComboBox so Carbon clears the
   * displayed value when the parent component filter changes.
   */
  @Input() serviceInstanceComboKey = 0;

  readonly componentPlaceholder = $localize`Select component`;
  readonly serviceInstancePlaceholder = $localize`Select service instance`;
  readonly levelPlaceholder = $localize`Select level`;

  @Output() componentSelected = new EventEmitter<CentralizedLogFilterItem>();
  @Output() componentCleared = new EventEmitter<void>();
  @Output() serviceInstanceSelected = new EventEmitter<CentralizedLogFilterItem>();
  @Output() serviceInstanceCleared = new EventEmitter<void>();
  @Output() levelSelected = new EventEmitter<CentralizedLogFilterItem>();
  @Output() levelCleared = new EventEmitter<void>();

  onComponentSelected(event: ComboBoxSelectedEvent) {
    const item = this.asFilterItem(event);
    if (item) {
      this.componentSelected.emit(item);
    }
  }

  onServiceInstanceSelected(event: ComboBoxSelectedEvent) {
    const item = this.asFilterItem(event);
    if (item) {
      this.serviceInstanceSelected.emit(item);
    }
  }

  onLevelSelected(event: ComboBoxSelectedEvent) {
    const item = this.asFilterItem(event);
    if (item) {
      this.levelSelected.emit(item);
    }
  }

  /**
   * Carbon ComboBox may emit a single item (NVMe pattern) or an array.
   */
  private asFilterItem(event: ComboBoxSelectedEvent): CentralizedLogFilterItem | null {
    if (!event) {
      return null;
    }
    if (Array.isArray(event)) {
      return event.find((item) => item?.selected) || event[0] || null;
    }
    return event;
  }
}
