import { CommonModule } from '@angular/common';
import { NgModule } from '@angular/core';
import { RouterModule } from '@angular/router';

import { NgbDropdownModule } from '@ng-bootstrap/ng-bootstrap';
import {
  PlaceholderModule,
  IconModule,
  ThemeModule,
  ButtonModule,
  TagModule,
  InlineLoadingModule
} from 'carbon-components-angular';

import { ContextComponent } from '~/app/core/context/context.component';
import { SharedModule } from '~/app/shared/shared.module';
import { ErrorComponent } from './error/error.component';
import { BlankLayoutComponent } from './layouts/blank-layout/blank-layout.component';
import { LoginLayoutComponent } from './layouts/login-layout/login-layout.component';
import { WorkbenchLayoutComponent } from './layouts/workbench-layout/workbench-layout.component';
import { NavigationModule } from './navigation/navigation.module';

@NgModule({
  imports: [
    CommonModule,
    NavigationModule,
    NgbDropdownModule,
    RouterModule,
    SharedModule,
    PlaceholderModule,
    IconModule,
    ThemeModule,
    ButtonModule,
    TagModule,
    InlineLoadingModule,
    ContextComponent
  ],
  exports: [NavigationModule, ContextComponent],
  declarations: [
    WorkbenchLayoutComponent,
    BlankLayoutComponent,
    LoginLayoutComponent,
    ErrorComponent
  ]
})
export class CoreModule {}
