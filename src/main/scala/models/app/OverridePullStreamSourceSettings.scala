package com.sneaksanddata.arcane.stream_pull
package models.app

import com.sneaksanddata.arcane.framework.models.settings.sources.modification.DefaultOverrideDataRowModificationSettings
import com.sneaksanddata.arcane.framework.models.settings.sources.pullstream.DefaultPullStreamSourceSettings
import com.sneaksanddata.arcane.framework.models.settings.sources.{
  DefaultOverrideSourceBufferingSettings,
  DefaultSourceBufferingSettings,
  OverrideStreamSourceSettings
}
import upickle.ReadWriter

/** A partial override of `PullStreamSourceSettings` provided by the Arcane operator via the environment variable. Not
  * applied yet, see the TODO note on `PullStreamPluginContext.merge`.
  */
case class OverridePullStreamSourceSettings(
    override val configuration: Option[DefaultPullStreamSourceSettings] = None,
    override val buffering: Option[DefaultOverrideSourceBufferingSettings] = None,
    override val modifications: Option[DefaultOverrideDataRowModificationSettings] = None
) extends OverrideStreamSourceSettings derives ReadWriter:
  override type SourceSettingsOverrideType = DefaultPullStreamSourceSettings
