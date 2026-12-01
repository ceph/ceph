import { Directive, Host, Input, OnDestroy, OnInit } from '@angular/core';
import { IconButton } from 'carbon-components-angular';
import { Subject } from 'rxjs';
import { takeUntil } from 'rxjs/operators';

@Directive({
  selector: '[cdPasswordButton]',
  exportAs: 'cdPasswordButton',
  standalone: false
})
export class PasswordButtonDirective implements OnInit, OnDestroy {
  @Input()
  private cdPasswordButton: string;

  passwordVisible = false;

  private destroy$ = new Subject<void>();

  constructor(@Host() private iconButton: IconButton) {}

  ngOnInit() {
    this.iconButton.click.pipe(takeUntil(this.destroy$)).subscribe(() => this.toggle());
  }

  ngOnDestroy() {
    this.destroy$.next();
    this.destroy$.complete();
  }

  private getInputElement() {
    return document.getElementById(this.cdPasswordButton) as HTMLInputElement;
  }

  private toggle() {
    const inputElement = this.getInputElement();
    if (!inputElement) {
      return;
    }
    // Modify the type of the input field.
    inputElement.type = inputElement.type === 'password' ? 'text' : 'password';
    this.passwordVisible = inputElement.type === 'text';
  }
}
