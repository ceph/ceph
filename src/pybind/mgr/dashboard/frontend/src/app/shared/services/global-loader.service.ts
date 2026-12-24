import { Injectable, signal } from '@angular/core';

@Injectable({
  providedIn: 'root'
})
export class GlobalLoaderService {
  readonly message = signal<string | null>(null);

  start(message: string): void {
    this.message.set(message);
  }

  stop(): void {
    this.message.set(null);
  }
}
