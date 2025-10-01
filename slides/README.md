Slides for the SIEM Logs Q&A PoC meetup.

How to generate a PPTX (requires Pandoc):

1) Install Pandoc (https://pandoc.org/install.html)
2) From repo root:

   pandoc -t pptx -o slides/meetup-demo.pptx slides/meetup-demo.md

Optional: set a reference theme (PowerPoint template) if you have one:

   pandoc -t pptx -o slides/meetup-demo.pptx \
     --reference-doc=slides/reference.pptx \
     slides/meetup-demo.md

Notes
- The deck is designed to mirror the guided demo script `./demo_siem_rag.sh`.
- You can present directly from the Markdown using any Markdown presenter, or export to PPTX for sharing.
- If Pandoc isn’t available, open `meetup-demo.md` in an editor or Markdown app for presenting.

