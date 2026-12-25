import { ComponentFixture, TestBed } from '@angular/core/testing';
import { RgwTopicFormComponent } from './rgw-topic-form.component';
import { RgwTopicService } from '~/app/shared/api/rgw-topic.service';
import { NotificationService } from '~/app/shared/services/notification.service';
import { RouterTestingModule } from '@angular/router/testing';
import { ReactiveFormsModule } from '@angular/forms';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { TextAreaJsonFormatterService } from '~/app/shared/services/text-area-json-formatter.service';
import { SharedModule } from '~/app/shared/shared.module';

import { GridModule, InputModule, SelectModule } from 'carbon-components-angular';
import { NO_ERRORS_SCHEMA } from '@angular/compiler';
import { of } from 'rxjs';

describe('RgwTopicFormComponent', () => {
  let component: RgwTopicFormComponent;
  let fixture: ComponentFixture<RgwTopicFormComponent>;
  let textAreaJsonFormatterService: TextAreaJsonFormatterService;

  const mockNotificationService = {
    show: jest.fn()
  };
  const mockRouter = {
    navigate: jest.fn(),
    url: '/rgw/topic/create'
  };

  const mockActivatedRoute = {
    snapshot: {
      paramMap: {
        get: jest.fn()
      }
    }
  };
  beforeEach(async () => {
    await TestBed.configureTestingModule({
      declarations: [RgwTopicFormComponent],
      imports: [
        ReactiveFormsModule,
        RouterTestingModule,
        HttpClientTestingModule,
        SharedModule,
        SelectModule,
        GridModule,
        InputModule
      ],
      providers: [
        RgwTopicService,
        TextAreaJsonFormatterService,
        {
          provide: ActionLabelsI18n,
          useValue: { CREATE: 'Create', EDIT: 'Edit', Delete: 'Delete' }
        },
        {
          provide: NotificationService,
          useValue: mockNotificationService
        },
        { provide: 'Router', useValue: mockRouter },
        { provide: 'ActivatedRoute', useValue: mockActivatedRoute }
      ],
      schemas: [NO_ERRORS_SCHEMA]
    }).compileComponents();
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(RgwTopicFormComponent);
    component = fixture.componentInstance;
    textAreaJsonFormatterService = TestBed.inject(TextAreaJsonFormatterService);
    fixture.detectChanges();
  });

  it('should create the component', () => {
    expect(component).toBeTruthy();
  });

  it('should initialize the form correctly', () => {
    const form = component.topicForm;
    expect(form).toBeDefined();
    expect(form.get('name')).toBeDefined();
    expect(form.get('owner')).toBeDefined();
    expect(form.get('push_endpoint')).toBeDefined();
  });

  it('should generate push endpoint for HTTP', () => {
    component.topicForm.setValue({
      owner: 'dashboard',
      name: 'Testtopic',
      OpaqueData: 'test@123',
      endpointType: 'HTTP',
      fqdn: 'localhost',
      port: '80',
      push_endpoint: 'http://localhost:80',
      verify_ssl: false,
      persistent: 'true',
      max_retries: '3',
      time_to_live: '100',
      retry_sleep_duration: '10',
      policy: '{}',
      cloud_events: 'true',
      user: '',
      password: '',
      vhost: '',
      ca_location: '',
      amqp_exchange: '',
      ack_level: '',
      use_ssl: false,
      kafka_brokers: '',
      mechanism: '',
      enable_ssl: false
    });
    component.generatePushEndpoint(false);
    expect(component.topicForm.get('push_endpoint')?.value).toBe('http://localhost:80');
  });

  it('should format JSON in the policy field on text area change', () => {
    const formatSpy = jest.spyOn(textAreaJsonFormatterService, 'format');
    const textArea: any = { nativeElement: { value: '{"key": "value"}' } };
    component.textAreaOnChange(textArea);
    expect(formatSpy).toHaveBeenCalledWith(textArea);
  });

  it('should generate HTTP push endpoint', () => {
    component.selectedOption = 'HTTP';
    component.topicForm.patchValue({
      fqdn: 'example.com',
      port: '8080',
      enable_ssl: false
    });

    component.generatePushEndpoint();
    expect(component.topicForm.get('push_endpoint')?.value).toBe('http://example.com:8080');
  });

  it('should reject AMQP and Kafka passwords that contain special characters', () => {
    const password = component.topicForm.get('password');
    component.topicForm.get('endpointType').setValue('AMQP');
    for (const value of ['p@ss', 'p#ss', 'p%ss', 'p^ss', 'p&ss', 'p*ss', 'p/ss', '%ZZ', 'p%2Fss']) {
      password.setValue(value);
      expect(password.hasError('specialCharacters')).toBe(true);
    }

    component.topicForm.get('endpointType').setValue('KAFKA');
    password.setValue('p@ss');
    expect(password.hasError('specialCharacters')).toBe(true);
  });

  it('should allow an alphanumeric AMQP or Kafka password', () => {
    const password = component.topicForm.get('password');
    component.topicForm.get('endpointType').setValue('KAFKA');
    for (const value of [
      'Secret123',
      'Secret-123',
      'Secret_123',
      'Secret.123',
      'Secret%2D123',
      ''
    ]) {
      password.setValue(value);
      expect(password.valid).toBe(true);
    }
  });

  it('should not apply the password rule to HTTP endpoints', () => {
    const password = component.topicForm.get('password');
    component.topicForm.get('endpointType').setValue('HTTP');
    password.setValue('p@ss');
    expect(password.valid).toBe(true);
  });

  it('should not submit when the password contains special characters', () => {
    const createSpy = jest.spyOn(component.rgwTopicService, 'create');
    const name = component.topicForm.get('name');
    name.clearAsyncValidators();
    name.updateValueAndValidity();
    component.selectedOption = 'AMQP';
    component.topicForm.patchValue({
      owner: 'dashboard',
      name: 'notify1',
      endpointType: 'AMQP',
      fqdn: 'mq.example.com',
      port: '5671',
      user: 'guest',
      password: 'p@ss'
    });
    const password = component.topicForm.get('password');
    expect(password.hasError('specialCharacters')).toBe(true);
    expect(component.topicForm.invalid).toBe(true);
    component.submitAction();
    expect(createSpy).not.toHaveBeenCalled();

    password.setValue('Secret123');
    expect(password.valid).toBe(true);
    expect(component.topicForm.valid).toBe(true);
  });

  it('should keep a percent-encoded password valid while editing a topic', () => {
    const createSpy = jest.spyOn(component.rgwTopicService, 'create').mockReturnValue(of({}));
    const name = component.topicForm.get('name');
    name.clearAsyncValidators();
    name.updateValueAndValidity();
    component.owners = [];
    component.editing = true;
    component.getPushUrlQueryValues({
      owner: 'dashboard',
      name: 'notify1',
      arn: 'arn:aws:sns:zg1::notify1',
      opaqueData: 'original',
      policy: '{}',
      key: 'dashboard:notify1',
      subscribed_buckets: [],
      dest: {
        push_endpoint: 'kafka://user:Secret%2D123@broker:9092',
        push_endpoint_args: '',
        push_endpoint_topic: 'notify1',
        stored_secret: false,
        persistent: false,
        persistent_queue: '',
        time_to_live: 0,
        max_retries: 0,
        retry_sleep_duration: 0
      }
    });

    const password = component.topicForm.get('password');
    expect(password.value).toBe('Secret%2D123');
    expect(password.hasError('specialCharacters')).toBe(false);
    expect(password.valid).toBe(true);

    component.topicForm.get('OpaqueData').setValue('updated');
    name.clearAsyncValidators();
    name.updateValueAndValidity();
    expect(component.topicForm.valid).toBe(true);
    component.submitAction();
    expect(createSpy).toHaveBeenCalled();
  });

  it('should generate AMQP push endpoint with auth', () => {
    component.selectedOption = 'AMQP';
    component.topicForm.patchValue({
      user: 'guest',
      password: 'guest',
      fqdn: 'mq.example.com',
      port: '5672',
      vhost: '/'
    });

    component.generatePushEndpoint();
    expect(component.topicForm.get('push_endpoint')?.value).toBe(
      'amqps://guest:guest@mq.example.com:5672/'
    );
  });

  it('should disable verify_ssl and use_ssl when enable_ssl is false', () => {
    component.topicForm.patchValue({ enable_ssl: false });
    component.topicForm.get('enable_ssl')?.setValue(false);
    fixture.detectChanges();

    expect(component.topicForm.get('verify_ssl')?.value).toBe(false);
    expect(component.topicForm.get('use_ssl')?.value).toBe(false);
  });
});
