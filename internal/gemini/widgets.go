package gemini

import (
	"encoding/json"
	"fmt"
	"html"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// widgetTags lists the card widget tags rendered in the web UI body: Sequence, TemplateWidget, and Carousel.
var widgetTags = []string{"Sequence", "TemplateWidget", "Carousel"}

// widgetOpenPattern matches a widget opening tag at the start of a line.
var widgetOpenPattern = regexp.MustCompile(`^<(Sequence|TemplateWidget|Carousel)(?:[\s>]|$)`)

// widgetAttributePattern matches a single attribute inside a widget tag.
var widgetAttributePattern = regexp.MustCompile(`([A-Za-z_][\w-]*)="([^"]*)"`)

// videoPlaceholderPattern matches the index into rich content group 5 for video carousel placeholders.
var videoPlaceholderPattern = regexp.MustCompile(`^youtube_video_(\d+)$`)

// renderWidgets converts line-leading Sequence, checklist TemplateWidget, and video Carousel blocks outside code blocks to Markdown; an unclosed Sequence emits already-closed Steps, while other unclosed widgets and a trailing line that may be a partial opening tag are truncated from that line.
func renderWidgets(candidate []any, raw string) string {
	if !strings.Contains(raw, "<") {
		return raw
	}
	if !strings.Contains(raw, "<Sequence") && !strings.Contains(raw, "<TemplateWidget") && !strings.Contains(raw, "<Carousel") {
		lastNL := strings.LastIndexByte(raw, '\n')
		if !widgetPrefix(strings.TrimSpace(raw[lastNL+1:])) {
			return raw
		}
	}
	lines := strings.Split(raw, "\n")
	var output []string
	fence := ""
	for index := 0; index < len(lines); index++ {
		line := lines[index]
		trimmed := strings.TrimSpace(line)
		switch {
		case fence != "":
			if closesFence(line, fence) {
				fence = ""
			}
			output = append(output, line)
			continue
		case fenceOpening(line) != "":
			fence = fenceOpening(line)
			output = append(output, line)
			continue
		}
		if index == len(lines)-1 && widgetPrefix(trimmed) {
			break
		}
		match := widgetOpenPattern.FindStringSubmatch(trimmed)
		if match == nil {
			output = append(output, line)
			continue
		}
		end := -1
		for next := index + 1; next < len(lines); next++ {
			if strings.TrimSpace(lines[next]) == "</"+match[1]+">" {
				end = next
				break
			}
		}
		if end < 0 {
			if match[1] == "Sequence" {
				if rendered := renderSequence(lines[index+1:]); rendered != "" {
					output = append(output, rendered)
				}
			}
			break
		}
		if match[1] == "Carousel" && !slices.ContainsFunc(lines[index+1:end], func(child string) bool { return strings.HasPrefix(strings.TrimSpace(child), "<Video") }) {
			output = append(output, lines[index:end+1]...)
			index = end
			continue
		}
		if rendered := renderWidget(candidate, match[1], widgetAttributes(trimmed), lines[index+1:end]); rendered != "" {
			output = append(output, rendered)
		}
		index = end
	}
	return strings.Join(output, "\n")
}

// widgetPrefix reports whether the final line could be an incomplete widget opening tag.
func widgetPrefix(line string) bool {
	if !strings.HasPrefix(line, "<") || strings.HasSuffix(line, ">") {
		return false
	}
	name, _, _ := strings.Cut(line[1:], " ")
	for _, tag := range widgetTags {
		if strings.HasPrefix(tag, name) || name == tag {
			return true
		}
	}
	return false
}

// widgetAttributes parses attributes from a widget opening tag.
func widgetAttributes(tag string) map[string]string {
	attributes := make(map[string]string)
	for _, match := range widgetAttributePattern.FindAllStringSubmatch(tag, -1) {
		attributes[match[1]] = html.UnescapeString(match[2])
	}
	return attributes
}

// renderWidget converts a widget's body lines into Markdown, returning empty for unmatched video carousels.
func renderWidget(candidate []any, name string, attributes map[string]string, body []string) string {
	switch name {
	case "Sequence":
		return renderSequence(body)
	case "Carousel":
		return renderVideoCarousel(candidate, body)
	}
	return renderTemplate(attributes, body)
}

// renderSequence formats each closed Step with a numbered bold title, subtitle, and dedented body, omitting any unclosed Step.
func renderSequence(body []string) string {
	var steps []string
	for index := 0; index < len(body); index++ {
		tag := strings.TrimSpace(body[index])
		if !strings.HasPrefix(tag, "<Step") {
			continue
		}
		attributes := widgetAttributes(tag)
		var content []string
		if !strings.HasSuffix(tag, "/>") {
			closing := slices.IndexFunc(body[index+1:], func(line string) bool { return strings.TrimSpace(line) == "</Step>" })
			if closing < 0 {
				break
			}
			content = body[index+1 : index+1+closing]
			index += 1 + closing
		}
		step := fmt.Sprintf("**%d. %s**", len(steps)+1, attributes["title"])
		if attributes["subtitle"] != "" {
			step += " — " + attributes["subtitle"]
		}
		if text := strings.TrimSpace(dedent(content)); text != "" {
			step += "\n\n" + text
		}
		steps = append(steps, step)
	}
	return strings.Join(steps, "\n\n")
}

// dedent strips common leading whitespace from lines, turning whitespace-only lines into empty lines.
func dedent(lines []string) string {
	common := -1
	for _, line := range lines {
		if strings.TrimSpace(line) != "" {
			indent := len(line) - len(strings.TrimLeft(line, " \t"))
			if common < 0 || indent < common {
				common = indent
			}
		}
	}
	result := make([]string, len(lines))
	for index, line := range lines {
		if strings.TrimSpace(line) != "" {
			result[index] = line[common:]
		}
	}
	return strings.Join(result, "\n")
}

// renderVideoCarousel replaces video placeholders with a Markdown list of video links from rich content group 5.
func renderVideoCarousel(candidate []any, body []string) string {
	groups, _ := richContentField(candidate, 4)
	list, _ := groups.([]any)
	var items []string
	for _, line := range body {
		match := videoPlaceholderPattern.FindStringSubmatch(widgetAttributes(line)["component_placeholder_id"])
		if match == nil {
			continue
		}
		group, _ := strconv.Atoi(match[1])
		if group >= len(list) {
			continue
		}
		videos, _ := valueAt(list[group], 4, 0)
		entries, _ := videos.([]any)
		for _, entry := range entries {
			title, _ := stringAt(entry, 0)
			link, _ := stringAt(entry, 2)
			channel, _ := stringAt(entry, 3)
			if title == "" || link == "" {
				continue
			}
			item := fmt.Sprintf("- [%s](%s)", title, link)
			if channel != "" {
				item += " — " + channel
			}
			items = append(items, item)
		}
	}
	return strings.Join(items, "\n")
}

// renderTemplate formats a template card as a bold header plus content: checklist JSON is rendered as grouped task lists, while other templates keep their raw content.
func renderTemplate(attributes map[string]string, body []string) string {
	head := ""
	if attributes["header_title"] != "" {
		head = "**" + attributes["header_title"] + "**\n\n"
	}
	content := strings.TrimSpace(dedent(body))
	if attributes["templateName"] == "checklist" {
		if list := renderChecklist(content); list != "" {
			return head + list
		}
	}
	return strings.TrimSpace(head + content)
}

// renderChecklist converts JSON inside a checklist template code block into grouped task lists, returning empty if unparseable.
func renderChecklist(content string) string {
	content = strings.TrimSuffix(strings.TrimPrefix(strings.TrimPrefix(content, "```json"), "```"), "```")
	var data struct {
		Categories []string `json:"categories"`
		Items      []struct {
			Label    string   `json:"label"`
			Category string   `json:"category"`
			Sublines []string `json:"sublines"`
			Checked  bool     `json:"checked"`
		} `json:"items"`
	}
	if json.Unmarshal([]byte(content), &data) != nil || len(data.Items) == 0 {
		return ""
	}
	categories := slices.Clone(data.Categories)
	for _, item := range data.Items {
		if !slices.Contains(categories, item.Category) {
			categories = append(categories, item.Category)
		}
	}
	var sections []string
	for _, category := range categories {
		var lines []string
		if category != "" {
			lines = append(lines, "**"+category+"**")
		}
		for _, item := range data.Items {
			if item.Category != category {
				continue
			}
			box := "[ ]"
			if item.Checked {
				box = "[x]"
			}
			line := "- " + box + " " + item.Label
			if len(item.Sublines) > 0 {
				line += " — " + strings.Join(item.Sublines, "; ")
			}
			lines = append(lines, line)
		}
		if len(lines) > 0 && strings.HasPrefix(lines[len(lines)-1], "- ") {
			sections = append(sections, strings.Join(lines, "\n"))
		}
	}
	return strings.Join(sections, "\n\n")
}
