import { Component, Input, OnChanges, ChangeDetectionStrategy } from '@angular/core';

export type OverviewValue = string | number | boolean | null | undefined;

export interface OverviewField {
  /* Human-readable label shown for the field. */
  label: string;
  /* Optional helper text shown next to the label. */
  helperText?: string;
  /* Single value rendered for text/status fields. */
  value?: OverviewValue;
  /* Multiple values rendered when the field uses tag display. */
  values?: OverviewValue[];
  /**
   * Selects how the field value should be presented:
   * - `text`: plain text value.
   * - `status`: value with status styling and icon.
   * - `tags`: multiple values rendered as tags.
   * - `password`: read-only masked password field.
   * - `link`: value rendered as a router link.
   */
  type?: 'text' | 'status' | 'tags' | 'password' | 'link';
  /* Visual tone used by status rendering (icon/text styling). */
  status?: 'success' | 'warning' | 'danger' | 'info';
  /* Fallback text shown when the value is empty. */
  emptyText?: string;
  /* Router link target used when type is 'link'. */
  routerLink?: string | unknown[];
  /* Optional tooltip description rendered on the value using cds-tooltip-definition. */
  tooltip?: string;
}

/* This component doesn't add its own outer spacing; apply spacing utility classes (e.g. `cds-mb-5`) where it's used. */
@Component({
  selector: 'cd-resource-overview-card',
  templateUrl: './resource-overview-card.component.html',
  styleUrls: ['./resource-overview-card.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class OverviewComponent implements OnChanges {
  /* Title shown at the top of the overview card. */
  @Input() title = '';
  /* Displays field placeholders while data is loading. */
  @Input() loading = false;
  /* Fields rendered in the overview card. */
  @Input() fields: OverviewField[] = [];
  /* Number of columns used to layout the fields. */
  @Input() columns = 3;
  /* When true, renders the footer slot with a top divider. */
  @Input() showFooter = false;

  loadingPlaceholders: number[] = Array.from({ length: this.columns }, (_, index) => index);

  ngOnChanges(): void {
    const count = this.fields.length || this.columns;
    this.loadingPlaceholders = Array.from({ length: Math.max(1, count) }, (_, index) => index);
  }
}
