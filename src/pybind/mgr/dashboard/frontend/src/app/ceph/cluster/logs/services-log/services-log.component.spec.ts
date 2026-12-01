import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ComponentFixture, TestBed } from '@angular/core/testing';

import { configureTestBed } from '~/testing/unit-test-helper';
import { ServicesLogComponent } from './services-log.component';

describe('ServicesLogComponent', () => {
  let component: ServicesLogComponent;
  let fixture: ComponentFixture<ServicesLogComponent>;

  configureTestBed({
    imports: [HttpClientTestingModule, ServicesLogComponent]
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(ServicesLogComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
