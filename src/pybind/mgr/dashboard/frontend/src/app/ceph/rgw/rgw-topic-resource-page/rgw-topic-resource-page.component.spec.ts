import { ComponentFixture, TestBed } from '@angular/core/testing';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { RouterTestingModule } from '@angular/router/testing';
import { ActivatedRoute, convertToParamMap } from '@angular/router';
import { of } from 'rxjs';

import { ComponentsModule } from '~/app/shared/components/components.module';
import { PipesModule } from '~/app/shared/pipes/pipes.module';
import { RgwTopicResourcePageComponent } from './rgw-topic-resource-page.component';
import { RgwTopicService } from '~/app/shared/api/rgw-topic.service';
import { Topic } from '~/app/shared/models/topic.model';

describe('RgwTopicResourcePageComponent', () => {
  let component: RgwTopicResourcePageComponent;
  let fixture: ComponentFixture<RgwTopicResourcePageComponent>;
  let rgwTopicServiceSpy: { getTopic: jest.Mock; getSubscribedBuckets: jest.Mock };

  const mockTopic: Topic = {
    name: 'test-topic',
    owner: 'test-user',
    arn: 'arn:aws:sns:us-east-1:123456789012:test-topic',
    policy: '{"Version":"2012-10-17"}',
    subscribed_buckets: [],
    dest: {
      push_endpoint: 'http://localhost:8080',
      push_endpoint_args: '',
      push_endpoint_topic: 'test-topic',
      stored_secret: false,
      persistent: false,
      persistent_queue: 'false',
      time_to_live: 60,
      max_retries: 3,
      retry_sleep_duration: 10
    },
    key: 'test-key',
    opaqueData: ''
  };

  beforeEach(async () => {
    rgwTopicServiceSpy = {
      getTopic: jest.fn().mockReturnValue(of(mockTopic)),
      getSubscribedBuckets: jest.fn().mockReturnValue(of(['bucket-1']))
    };

    await TestBed.configureTestingModule({
      declarations: [RgwTopicResourcePageComponent],
      imports: [ComponentsModule, HttpClientTestingModule, PipesModule, RouterTestingModule],
      providers: [
        { provide: RgwTopicService, useValue: rgwTopicServiceSpy },
        {
          provide: ActivatedRoute,
          useValue: {
            data: of({ section: 'overview' }),
            parent: {
              paramMap: of(convertToParamMap({ name: 'test-topic' }))
            }
          }
        }
      ]
    }).compileComponents();

    fixture = TestBed.createComponent(RgwTopicResourcePageComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });

  it('should set section from route data', () => {
    expect(component.section).toBe('overview');
  });

  it('should load topic details without subscribed buckets', () => {
    expect(rgwTopicServiceSpy.getTopic).toHaveBeenCalledWith('test-topic');
    expect(rgwTopicServiceSpy.getSubscribedBuckets).not.toHaveBeenCalled();
  });

  it('should show an error when subscribed buckets could not be loaded', () => {
    component.section = 'subscribed-buckets';
    component.topic = { ...mockTopic, subscribed_buckets: null };
    component.hasTopic = true;
    fixture.detectChanges();

    const alert = fixture.nativeElement.querySelector('cd-alert-panel');
    expect(alert.textContent).toContain('Subscribed buckets are unavailable.');
    expect(fixture.nativeElement.querySelector('cd-table-key-value')).toBeFalsy();
  });

  it('should show an empty list when the topic has no subscriptions', () => {
    component.section = 'subscribed-buckets';
    component.topic = mockTopic;
    component.hasTopic = true;
    fixture.detectChanges();

    expect(component.subscribedBucketsUnavailable).toBe(false);
    expect(component.topic.subscribed_buckets).toEqual([]);
    expect(fixture.nativeElement.querySelector('cd-alert-panel')).toBeFalsy();
    expect(fixture.nativeElement.querySelector('cd-table-key-value')).toBeTruthy();
  });
});

describe('RgwTopicResourcePageComponent subscribed buckets', () => {
  let component: RgwTopicResourcePageComponent;
  let fixture: ComponentFixture<RgwTopicResourcePageComponent>;
  let rgwTopicServiceSpy: { getTopic: jest.Mock; getSubscribedBuckets: jest.Mock };

  const mockTopic: Topic = {
    name: 'test-topic',
    owner: 'test-user',
    arn: 'arn:aws:sns:us-east-1:123456789012:test-topic',
    policy: '{}',
    dest: {
      push_endpoint: 'http://localhost:8080',
      push_endpoint_args: '',
      push_endpoint_topic: 'test-topic',
      stored_secret: false,
      persistent: false,
      persistent_queue: 'false',
      time_to_live: 60,
      max_retries: 3,
      retry_sleep_duration: 10
    },
    key: 'test-key',
    opaqueData: ''
  };

  beforeEach(async () => {
    rgwTopicServiceSpy = {
      getTopic: jest.fn().mockReturnValue(of(mockTopic)),
      getSubscribedBuckets: jest.fn().mockReturnValue(of(['bucket-1']))
    };

    await TestBed.configureTestingModule({
      declarations: [RgwTopicResourcePageComponent],
      imports: [ComponentsModule, HttpClientTestingModule, PipesModule, RouterTestingModule],
      providers: [
        { provide: RgwTopicService, useValue: rgwTopicServiceSpy },
        {
          provide: ActivatedRoute,
          useValue: {
            data: of({ section: 'subscribed-buckets' }),
            parent: {
              paramMap: of(convertToParamMap({ name: 'test-topic' }))
            }
          }
        }
      ]
    }).compileComponents();

    fixture = TestBed.createComponent(RgwTopicResourcePageComponent);
    component = fixture.componentInstance;
    fixture.detectChanges();
  });

  it('should load subscribed buckets when that section is opened', () => {
    expect(rgwTopicServiceSpy.getTopic).toHaveBeenCalledWith('test-topic');
    expect(rgwTopicServiceSpy.getSubscribedBuckets).toHaveBeenCalledWith('test-topic');
    expect(component.topic.subscribed_buckets).toEqual(['bucket-1']);
    expect(component.subscribedBucketsUnavailable).toBe(false);
    expect(fixture.nativeElement.querySelector('cd-alert-panel')).toBeFalsy();
    expect(fixture.nativeElement.querySelector('cd-table-key-value')).toBeTruthy();
  });
});
