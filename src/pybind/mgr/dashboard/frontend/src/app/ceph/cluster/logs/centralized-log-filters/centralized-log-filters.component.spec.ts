import { ComponentFixture, TestBed } from '@angular/core/testing';

import { configureTestBed } from '~/testing/unit-test-helper';
import { CENTRALIZED_LOG_LEVEL_ALL } from '../centralized-log.model';
import { CentralizedLogFiltersComponent } from './centralized-log-filters.component';

describe('CentralizedLogFiltersComponent', () => {
  let component: CentralizedLogFiltersComponent;
  let fixture: ComponentFixture<CentralizedLogFiltersComponent>;

  configureTestBed({
    imports: [CentralizedLogFiltersComponent]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(CentralizedLogFiltersComponent);
    component = fixture.componentInstance;
    component.componentItems = [{ content: 'mgr', value: 'mgr', selected: true }];
    component.serviceInstanceItems = [{ content: 'mgr.x', value: 'mgr.x', selected: false }];
    component.levelItems = [
      { content: 'All', value: CENTRALIZED_LOG_LEVEL_ALL, selected: true },
      { content: 'ERR', value: 'error', selected: false }
    ];
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should render three combo boxes', () => {
    const combos = fixture.nativeElement.querySelectorAll('cds-combo-box');
    expect(combos.length).toBe(3);
    expect(fixture.nativeElement.querySelector('.centralized-log-filters')).toBeTruthy();
  });

  it('should emit selection and clear events', () => {
    spyOn(component.componentSelected, 'emit');
    spyOn(component.componentCleared, 'emit');
    spyOn(component.serviceInstanceSelected, 'emit');
    spyOn(component.serviceInstanceCleared, 'emit');
    spyOn(component.levelSelected, 'emit');
    spyOn(component.levelCleared, 'emit');

    component.onComponentSelected({ content: 'osd', value: 'osd', selected: true });
    expect(component.componentSelected.emit).toHaveBeenCalledWith({
      content: 'osd',
      value: 'osd',
      selected: true
    });
    component.componentCleared.emit();
    expect(component.componentCleared.emit).toHaveBeenCalled();

    component.onServiceInstanceSelected({ content: 'osd.0', value: 'osd.0', selected: true });
    expect(component.serviceInstanceSelected.emit).toHaveBeenCalledWith({
      content: 'osd.0',
      value: 'osd.0',
      selected: true
    });
    component.serviceInstanceCleared.emit();
    expect(component.serviceInstanceCleared.emit).toHaveBeenCalled();

    component.onLevelSelected({ content: 'All', value: CENTRALIZED_LOG_LEVEL_ALL, selected: true });
    expect(component.levelSelected.emit).toHaveBeenCalledWith({
      content: 'All',
      value: CENTRALIZED_LOG_LEVEL_ALL,
      selected: true
    });
    component.levelCleared.emit();
    expect(component.levelCleared.emit).toHaveBeenCalled();
  });
});
