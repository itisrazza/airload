@tool
extends EditorPlugin

const OUTPUTS := {"Linux": "game", "Windows Desktop": "game.exe", "macOS": "game.app"}

var panel := VBoxContainer.new()
var preset := OptionButton.new()
var device := LineEdit.new()
var executable := LineEdit.new()
var debug := CheckBox.new()
var port := SpinBox.new()
var run := Button.new()
var stop := Button.new()
var status := Label.new()

var process := {}
var exporting := false
var stopping := false
var staging: DirAccess
var output: String
var pending := {}
var ansi := RegEx.create_from_string("\\x1b\\[[0-9;]*m")


func _enter_tree() -> void:
	var settings := EditorInterface.get_editor_settings()
	var config := HBoxContainer.new()
	panel.add_child(config)
	_field(config, "Airload CLI", executable)
	executable.text = settings.get_project_metadata("airload", "cli", "airload")
	_field(config, "Receiver", device)
	device.text = settings.get_project_metadata("airload", "device", "127.0.0.1:4587")

	var actions := HBoxContainer.new()
	panel.add_child(actions)
	_field(actions, "Export preset", preset)
	var refresh := Button.new()
	refresh.text = "Refresh"
	refresh.pressed.connect(_refresh)
	actions.add_child(refresh)
	debug.text = "Remote debug"
	debug.tooltip_text = "Enable Debug → Keep Debug Server Open before running."
	debug.button_pressed = settings.get_project_metadata("airload", "debug", false)
	actions.add_child(debug)
	port.min_value = 1
	port.max_value = 65535
	port.value = settings.get_project_metadata("airload", "port", settings.get_setting("network/debug/remote_port"))
	port.tooltip_text = "Godot editor debugger port"
	actions.add_child(port)
	run.text = "Run"
	run.pressed.connect(_run)
	actions.add_child(run)
	stop.text = "Stop"
	stop.pressed.connect(_stop)
	stop.disabled = true
	actions.add_child(stop)
	status.autowrap_mode = TextServer.AUTOWRAP_WORD_SMART
	panel.add_child(status)
	add_control_to_bottom_panel(panel, "Airload")
	_refresh()
	set_process(false)


func _field(row: HBoxContainer, title: String, control: Control) -> void:
	var label := Label.new()
	label.text = title
	row.add_child(label)
	control.size_flags_horizontal = Control.SIZE_EXPAND_FILL
	row.add_child(control)


func _refresh() -> void:
	var selected: String = EditorInterface.get_editor_settings().get_project_metadata("airload", "preset", "")
	if preset.selected >= 0:
		selected = preset.text
	preset.clear()
	var cfg := ConfigFile.new()
	if cfg.load("res://export_presets.cfg") == OK:
		for section in cfg.get_sections():
			if not section.begins_with("preset.") or section.ends_with(".options"):
				continue
			var platform: String = cfg.get_value(section, "platform", "")
			if platform in OUTPUTS:
				var title: String = cfg.get_value(section, "name", "")
				preset.add_item(title)
				preset.set_item_metadata(preset.item_count - 1, OUTPUTS[platform])
				if selected == title:
					preset.select(preset.item_count - 1)
	if process.is_empty():
		run.disabled = preset.item_count == 0
		status.text = "Add a desktop preset in Project → Export, then refresh." if run.disabled else "Ready"


func _run() -> void:
	if not process.is_empty() or preset.selected < 0:
		return
	if executable.text.strip_edges().is_empty() or device.text.strip_edges().is_empty():
		status.text = "Enter the Airload executable and receiver address."
		return
	var settings := EditorInterface.get_editor_settings()
	if debug.button_pressed and not _debug_server_open():
		status.text = "Turn on Debug → Keep Debug Server Open, then run again."
		return
	settings.set_project_metadata("airload", "cli", executable.text.strip_edges())
	settings.set_project_metadata("airload", "device", device.text.strip_edges())
	settings.set_project_metadata("airload", "preset", preset.text)
	settings.set_project_metadata("airload", "debug", debug.button_pressed)
	settings.set_project_metadata("airload", "port", int(port.value))
	EditorInterface.save_all_scenes()
	staging = DirAccess.create_temp("airload")
	if not staging:
		status.text = "Cannot create a temporary export directory."
		return
	output = preset.get_item_metadata(preset.selected)
	exporting = true
	stopping = false
	_start(OS.get_executable_path(), [
		"--headless", "--path", ProjectSettings.globalize_path("res://"),
		"--export-debug", preset.text, staging.get_current_dir().path_join(output)
	])


func _debug_server_open() -> bool:
	return EditorInterface.is_playing_scene() or EditorInterface.get_editor_settings().get_project_metadata(
		"debug_options", "server_keep_open", false)


func _deploy() -> void:
	var root := staging.get_current_dir()
	var entry := output
	if output.ends_with(".app"):
		var folder := output.path_join("Contents/MacOS")
		var files := DirAccess.get_files_at(root.path_join(folder))
		if files.size() != 1:
			_finish("Expected one executable in " + folder)
			return
		entry = folder.path_join(files[0])
	if not FileAccess.file_exists(root.path_join(entry)):
		_finish("Export did not produce " + entry)
		return
	var settings := EditorInterface.get_editor_settings()
	var receiver: String = settings.get_project_metadata("airload", "device")
	var args := PackedStringArray(["run", "--non-interactive", "--device", receiver, root, "--exec", entry])
	if settings.get_project_metadata("airload", "debug"):
		var target: int = settings.get_project_metadata("airload", "port")
		# Separate ports also allow the receiver and editor to share a machine.
		var listen := 6008 if target != 6008 else 6007
		args.append_array(["-R", "tcp:%d:127.0.0.1:%d" % [listen, target],
			"--", "--remote-debug", "tcp://127.0.0.1:%d" % listen])
	exporting = false
	_start(settings.get_project_metadata("airload", "cli"), args)


func _start(program: String, args: PackedStringArray) -> void:
	process = OS.execute_with_pipe(program, args, false)
	if process.is_empty():
		_finish("Cannot launch " + program)
		return
	pending = {"stdio": PackedByteArray(), "stderr": PackedByteArray()}
	run.disabled = true
	stop.disabled = false
	status.text = "Exporting…" if exporting else "Deploying and running… See Output for logs."
	set_process(true)


func _process(_delta: float) -> void:
	if process.is_empty():
		set_process(false)
		return
	var running := OS.is_process_running(process.pid)
	for stream in pending:
		var pipe: FileAccess = process[stream]
		var buffer: PackedByteArray = pending[stream]
		var chunk := pipe.get_buffer(65536)
		while not chunk.is_empty():
			buffer.append_array(chunk)
			if running:
				break
			chunk = pipe.get_buffer(65536)
		var end := buffer.rfind(10) + 1
		if not running or buffer.size() >= 65536:
			end = buffer.size()
		if end > 0:
			var text := buffer.slice(0, end).get_string_from_utf8().trim_suffix("\n")
			print("[Airload] ", ansi.sub(text, "", true))
			pending[stream] = buffer.slice(end)
	if running:
		return
	var code := OS.get_process_exit_code(process.pid)
	process.clear()
	if stopping:
		_finish("Stopped")
	elif exporting and code == 0:
		_deploy()
	else:
		var stage := "Export" if exporting else "Airload"
		_finish("%s exited with code %d. See Output for logs." % [stage, code])


func _stop() -> void:
	if process.is_empty() or stopping:
		return
	stopping = true
	stop.disabled = true
	status.text = "Stopping…"
	if exporting:
		OS.kill(process.pid)
	else:
		process.stdio.store_8(1)


func _finish(message: String) -> void:
	set_process(false)
	staging = null
	status.text = message
	run.disabled = preset.item_count == 0
	stop.disabled = true


func _exit_tree() -> void:
	_stop()
	process.clear()
	staging = null
	remove_control_from_bottom_panel(panel)
	panel.queue_free()
