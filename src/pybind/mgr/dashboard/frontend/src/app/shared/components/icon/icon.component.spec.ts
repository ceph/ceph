import { ComponentFixture, TestBed } from '@angular/core/testing';
import { IconModule } from 'carbon-components-angular';

import { configureTestBed } from '~/testing/unit-test-helper';
import { IconComponent } from './icon.component';
import { ComponentsModule } from '../components.module';

describe('IconComponent', () => {
  let component: IconComponent;
  let fixture: ComponentFixture<IconComponent>;

  configureTestBed({
    declarations: [IconComponent],
    imports: [IconModule, ComponentsModule]
  });

  const renderIcon = (ariaLabel?: string) => {
    fixture = TestBed.createComponent(IconComponent);
    component = fixture.componentInstance;
    component.type = 'success';
    if (ariaLabel !== undefined) {
      component.ariaLabel = ariaLabel;
    }
    fixture.detectChanges();
    return fixture.nativeElement.querySelector('svg') as SVGElement;
  };

  it('should create', () => {
    renderIcon();
    expect(component).toBeTruthy();
  });

  it('should hide a decorative icon from assistive technology', () => {
    const svg = renderIcon();
    expect(svg.getAttribute('aria-hidden')).toBe('true');
    expect(svg.getAttribute('aria-label')).toBeNull();
    expect(svg.getAttribute('role')).toBeNull();
  });

  it('should keep an icon decorative when the label is empty', () => {
    const svg = renderIcon('');
    expect(svg.getAttribute('aria-hidden')).toBe('true');
    expect(svg.getAttribute('aria-label')).toBeNull();
    expect(svg.getAttribute('role')).toBeNull();
  });

  it('should expose a labelled icon as an image with an accessible name', () => {
    const svg = renderIcon('Healthy');
    expect(svg.getAttribute('role')).toBe('img');
    expect(svg.getAttribute('aria-label')).toBe('Healthy');
    expect(svg.getAttribute('aria-hidden')).toBeNull();
  });

  it('should update accessibility attributes when the label changes', () => {
    const svg = renderIcon();

    // Initially decorative.
    expect(svg.getAttribute('aria-hidden')).toBe('true');
    expect(svg.getAttribute('aria-label')).toBeNull();
    expect(svg.getAttribute('role')).toBeNull();

    // Change to an informative icon.
    component.ariaLabel = 'Healthy';
    fixture.detectChanges();

    expect(svg.getAttribute('aria-label')).toBe('Healthy');
    expect(svg.getAttribute('role')).toBe('img');
    expect(svg.getAttribute('aria-hidden')).toBeNull();

    // Change back to a decorative icon.
    component.ariaLabel = '';
    fixture.detectChanges();

    expect(svg.getAttribute('aria-hidden')).toBe('true');
    expect(svg.getAttribute('aria-label')).toBeNull();
    expect(svg.getAttribute('role')).toBeNull();
  });
});
