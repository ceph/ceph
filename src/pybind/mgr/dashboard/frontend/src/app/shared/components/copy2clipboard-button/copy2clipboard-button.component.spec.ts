import { ComponentFixture, TestBed } from '@angular/core/testing';

import * as BrowserDetect from 'detect-browser';
import { NotificationService } from '~/app/shared/services/notification.service';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';

import { configureTestBed } from '~/testing/unit-test-helper';
import { Copy2ClipboardButtonComponent } from './copy2clipboard-button.component';

describe('Copy2ClipboardButtonComponent', () => {
  let component: Copy2ClipboardButtonComponent;

  configureTestBed({
    providers: [
      {
        provide: NotificationService,
        useValue: {
          show: jest.fn()
        }
      }
    ]
  });

  it('should create an instance', () => {
    component = new Copy2ClipboardButtonComponent(null);
    expect(component).toBeTruthy();
  });

  describe('test onClick behaviours', () => {
    let notificationService: NotificationService;
    let queryFn: jest.SpyInstance;
    let writeTextFn: jest.SpyInstance;

    beforeEach(() => {
      notificationService = TestBed.inject(NotificationService);
      component = new Copy2ClipboardButtonComponent(notificationService);
      jest.spyOn(component as any, 'getText').mockReturnValue('foo');
      Object.assign(navigator, {
        permissions: { query: jest.fn() },
        clipboard: {
          writeText: jest.fn()
        }
      });
      queryFn = jest.spyOn(navigator.permissions, 'query');
    });

    it('should not call permissions API', async () => {
      jest
        .spyOn(BrowserDetect, 'detect')
        .mockReturnValue({ name: 'firefox', version: '120.0.0', os: 'Linux', type: 'browser' });
      writeTextFn = jest.spyOn(navigator.clipboard, 'writeText').mockResolvedValue(undefined);

      await component.onClick();
      expect(queryFn).not.toHaveBeenCalled();
      expect(writeTextFn).toHaveBeenCalledWith('foo');
      expect(notificationService.show).toHaveBeenCalled();
    });

    it('should call permissions API', () => {
      jest
        .spyOn(BrowserDetect, 'detect')
        .mockReturnValue({ name: 'chrome', version: '120.0.0', os: 'Linux', type: 'browser' });
      jest.spyOn(navigator.permissions, 'query').mockResolvedValue({ state: 'granted' } as any);
      jest.spyOn(navigator.clipboard, 'writeText').mockResolvedValue(undefined);

      component.onClick();
      expect(queryFn).toHaveBeenCalled();
    });

    it('should show error notification when clipboard fails', async () => {
      jest.spyOn(BrowserDetect, 'detect').mockReturnValue({ name: 'firefox' } as any);
      jest.spyOn(navigator.clipboard, 'writeText').mockRejectedValue(new Error('Failed'));

      await component.onClick();
      await Promise.resolve();
      const calls = (notificationService.show as jest.Mock).mock.calls;
      expect(calls).toContainEqual([
        NotificationType.error,
        'Error',
        'Failed to copy text to the clipboard.'
      ]);
    });
  });

  describe('disabled input', () => {
    it('should default disabled to false', () => {
      component = new Copy2ClipboardButtonComponent(null);
      expect(component.disabled).toBe(false);
    });
  });

  describe('getText', () => {
    let textarea: HTMLTextAreaElement;
    let input: HTMLInputElement;
    let div: HTMLDivElement;

    beforeEach(() => {
      component = new Copy2ClipboardButtonComponent(TestBed.inject(NotificationService));
    });

    afterEach(() => {
      textarea?.remove();
      input?.remove();
      div?.remove();
    });

    it('should extract value from HTMLTextAreaElement', () => {
      textarea = document.createElement('textarea');
      textarea.id = 'copy-source-token';
      textarea.value = 'secret-token';
      textarea.textContent = '\n          ';
      document.body.appendChild(textarea);
      (component as any).source = textarea.id;

      expect((component as any).getText()).toBe('secret-token');
    });

    it('should extract value from HTMLInputElement', () => {
      input = document.createElement('input');
      input.id = 'copy-source-input';
      input.value = 'input-token';
      document.body.appendChild(input);
      (component as any).source = input.id;

      expect((component as any).getText()).toBe('input-token');
    });

    it('should extract textContent from other elements', () => {
      div = document.createElement('div');
      div.id = 'copy-source-div';
      div.textContent = 'div content';
      document.body.appendChild(div);
      (component as any).source = div.id;

      expect((component as any).getText()).toBe('div content');
    });

    it('should return empty string if element is not found', () => {
      (component as any).source = 'non-existent-id';
      expect((component as any).getText()).toBe('');
    });
  });

  describe('accessible name', () => {
    let fixture: ComponentFixture<Copy2ClipboardButtonComponent>;

    configureTestBed({
      declarations: [Copy2ClipboardButtonComponent],
      providers: [{ provide: NotificationService, useValue: { show: jest.fn() } }]
    });

    const getButton = (): HTMLButtonElement =>
      fixture.nativeElement.querySelector('button.clipboard-btn');

    beforeEach(() => {
      fixture = TestBed.createComponent(Copy2ClipboardButtonComponent);
    });

    it('should set an accessible label on the icon-only button', () => {
      fixture.detectChanges();
      expect(getButton().getAttribute('aria-label')).toBe('Copy to Clipboard');
    });

    it('should use visible text when text is set', () => {
      fixture.componentRef.setInput('text', 'my-token');
      fixture.detectChanges();

      expect(getButton().hasAttribute('aria-label')).toBe(false);
      expect(getButton().textContent).toContain('my-token');
    });
  });
});
