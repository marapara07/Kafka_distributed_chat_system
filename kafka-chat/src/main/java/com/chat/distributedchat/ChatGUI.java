package com.chat.distributedchat;

import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Cursor;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.event.MouseAdapter;
import java.awt.event.MouseEvent;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import javax.swing.Box;
import javax.swing.BoxLayout;
import javax.swing.JButton;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JSplitPane;
import javax.swing.JTabbedPane;
import javax.swing.JTextArea;
import javax.swing.JTextPane;
import javax.swing.SwingUtilities;
import javax.swing.UIManager;
import javax.swing.border.CompoundBorder;
import javax.swing.border.EmptyBorder;
import javax.swing.border.LineBorder;
import javax.swing.border.MatteBorder;
import javax.swing.text.BadLocationException;
import javax.swing.text.Style;
import javax.swing.text.StyleConstants;
import javax.swing.text.StyleContext;
import javax.swing.text.StyledDocument;


public class ChatGUI extends JFrame {

    private static final Color BG_DARK      = new Color(18, 18, 24);
    private static final Color BG_PANEL     = new Color(26, 26, 36);
    private static final Color BG_INPUT     = new Color(35, 35, 50);
    private static final Color ACCENT       = new Color(99, 102, 241);  
    private static final Color ACCENT_LIGHT = new Color(129, 140, 248);
    private static final Color GREEN_OK     = new Color(74, 222, 128);
    private static final Color YELLOW_WARN  = new Color(250, 204, 21);
    private static final Color RED_ERR      = new Color(248, 113, 113);
    private static final Color TEXT_PRIMARY = new Color(240, 240, 255);
    private static final Color TEXT_MUTED   = new Color(140, 140, 170);
    private static final Color MSG_USER     = new Color(129, 140, 248);
    private static final Color MSG_EVENT    = new Color(74, 222, 128);

    private static final String[] ROOMS = {"general", "tech", "random", "announcements"};
    private static final DateTimeFormatter TIME_FMT =
        DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.systemDefault());

    //UI Components
    private final Map<String, JTextPane>  roomPanes  = new LinkedHashMap<>();
    private final Map<String, StyleContext> roomStyles = new LinkedHashMap<>();
    private JTabbedPane                   tabbedPane;
    private JLabel                        broker1Status, broker2Status;
    private JLabel                        consumerGroupLabel;
    private JTextArea                     eventLog;
    private JLabel                        msgCountLabel;
    private int                           totalMessages = 0;

    //consumer
    private KafkaConsumerService consumer;
    private Thread               consumerThread;

    public ChatGUI() {
        super("Kafka Distributed Chat Monitor");
        setupUI();
        startConsumer(false);  
    }

    // UI Setup 
    private void setupUI() {
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        setSize(1100, 750);
        setMinimumSize(new Dimension(900, 600));
        setBackground(BG_DARK);

        setLayout(new BorderLayout(0, 0));

        add(buildHeader(),       BorderLayout.NORTH);
        add(buildCenterPanel(),  BorderLayout.CENTER);
        add(buildStatusBar(),    BorderLayout.SOUTH);

        setLocationRelativeTo(null);
        setVisible(true);

        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));
    }

    private JPanel buildHeader() {
        JPanel header = new JPanel(new BorderLayout());
        header.setBackground(BG_PANEL);
        header.setBorder(new EmptyBorder(12, 20, 12, 20));

        JLabel title = new JLabel("⚡ Kafka Distributed Chat");
        title.setFont(new Font("Monospaced", Font.BOLD, 18));
        title.setForeground(ACCENT_LIGHT);
        header.add(title, BorderLayout.WEST);

        JPanel rightPanel = new JPanel(new FlowLayout(FlowLayout.RIGHT, 12, 0));
        rightPanel.setBackground(BG_PANEL);

        broker1Status = makeBrokerLabel("kafka1:9092");
        broker2Status = makeBrokerLabel("kafka2:9093");
        rightPanel.add(broker1Status);
        rightPanel.add(broker2Status);

        JButton replayBtn = makeButton("⏮ Replay History", ACCENT);
        replayBtn.addActionListener(e -> replayHistory());
        rightPanel.add(replayBtn);

        JButton clearBtn = makeButton("✕ Clear", new Color(60, 60, 80));
        clearBtn.addActionListener(e -> clearAllRooms());
        rightPanel.add(clearBtn);

        header.add(rightPanel, BorderLayout.EAST);
        return header;
    }

    //tabs and side panel
    private JSplitPane buildCenterPanel() {
    
        tabbedPane = new JTabbedPane();
        tabbedPane.setBackground(BG_DARK);
        tabbedPane.setForeground(TEXT_PRIMARY);
        tabbedPane.setFont(new Font("Monospaced", Font.PLAIN, 13));

        for (String room : ROOMS) {
            JTextPane pane = buildRoomPane(room);
            roomPanes.put(room, pane);
            JScrollPane scroll = new JScrollPane(pane);
            scroll.setBorder(null);
            scroll.getViewport().setBackground(BG_DARK);
            tabbedPane.addTab("#" + room, scroll);
        }

        JPanel sidePanel = buildSidePanel();
        sidePanel.setPreferredSize(new Dimension(280, 0));

        JSplitPane split = new JSplitPane(JSplitPane.HORIZONTAL_SPLIT,
                                          tabbedPane, sidePanel);
        split.setDividerLocation(780);
        split.setDividerSize(3);
        split.setBorder(null);
        return split;
    }

    private JTextPane buildRoomPane(String room) {
        JTextPane pane = new JTextPane();
        pane.setEditable(false);
        pane.setBackground(BG_DARK);
        pane.setForeground(TEXT_PRIMARY);
        pane.setFont(new Font("Monospaced", Font.PLAIN, 13));
        pane.setBorder(new EmptyBorder(10, 12, 10, 12));
        roomStyles.put(room, new StyleContext());
        return pane;
    }

    private JPanel buildSidePanel() {
        JPanel panel = new JPanel();
        panel.setLayout(new BoxLayout(panel, BoxLayout.Y_AXIS));
        panel.setBackground(BG_PANEL);
        panel.setBorder(new EmptyBorder(12, 12, 12, 12));

        panel.add(makeSectionLabel("Consumer Group"));
        consumerGroupLabel = new JLabel("<html>Group: chat-gui-consumers<br>" +
                                        "Brokers: kafka1, kafka2<br>" +
                                        "Topics: chat-messages, chat-events</html>");
        consumerGroupLabel.setFont(new Font("Monospaced", Font.PLAIN, 11));
        consumerGroupLabel.setForeground(TEXT_MUTED);
        consumerGroupLabel.setBorder(new EmptyBorder(4, 0, 12, 0));
        panel.add(consumerGroupLabel);

        panel.add(makeSectionLabel("Statistics"));
        msgCountLabel = new JLabel("Messages received: 0");
        msgCountLabel.setFont(new Font("Monospaced", Font.PLAIN, 11));
        msgCountLabel.setForeground(ACCENT_LIGHT);
        msgCountLabel.setBorder(new EmptyBorder(4, 0, 12, 0));
        panel.add(msgCountLabel);


        panel.add(makeSectionLabel("System Events"));
        eventLog = new JTextArea();
        eventLog.setFont(new Font("Monospaced", Font.PLAIN, 11));
        eventLog.setForeground(MSG_EVENT);
        eventLog.setBackground(BG_DARK);
        eventLog.setEditable(false);
        eventLog.setLineWrap(true);
        JScrollPane eventScroll = new JScrollPane(eventLog);
        eventScroll.setBorder(new LineBorder(new Color(50, 50, 70)));
        eventScroll.setPreferredSize(new Dimension(260, 180));
        eventScroll.setMaximumSize(new Dimension(260, 180));
        panel.add(eventScroll);

        panel.add(Box.createVerticalGlue());
        return panel;
    }

    private JPanel buildStatusBar() {
        JPanel bar = new JPanel(new FlowLayout(FlowLayout.LEFT, 16, 4));
        bar.setBackground(new Color(14, 14, 20));
        bar.setBorder(new MatteBorder(1, 0, 0, 0, new Color(50, 50, 70)));

        JLabel status = new JLabel("● Connected to Kafka cluster");
        status.setFont(new Font("Monospaced", Font.PLAIN, 11));
        status.setForeground(GREEN_OK);
        bar.add(status);

        JLabel info = new JLabel("| Consumer Group: chat-gui-consumers | Replication Factor: 2 | Partitions: 3");
        info.setFont(new Font("Monospaced", Font.PLAIN, 11));
        info.setForeground(TEXT_MUTED);
        bar.add(info);

        return bar;
    }

    private void appendMessage(ChatMessage msg) {
        SwingUtilities.invokeLater(() -> {
            totalMessages++;
            msgCountLabel.setText("Messages received: " + totalMessages);

            if (msg.isEvent()) {
                String time = formatTime(msg.timestamp);
                String line = String.format("[%s] %s %s #%s%n",
                    time, msg.user, msg.type, msg.room);
                eventLog.append(line);
                eventLog.setCaretPosition(eventLog.getDocument().getLength());
                return;
            }

            String room = msg.room != null ? msg.room : "general";
            JTextPane pane = roomPanes.getOrDefault(room, roomPanes.get("general"));
            if (pane == null) return;

            String time = formatTime(msg.timestamp);
            String line = String.format("[%s] %s: %s%n", time, msg.user, msg.text);

            StyledDocument doc = pane.getStyledDocument();
            try {
                Style timeStyle = doc.addStyle("time_" + System.nanoTime(), null);
                StyleConstants.setForeground(timeStyle, TEXT_MUTED);
                StyleConstants.setFontFamily(timeStyle, "Monospaced");
                StyleConstants.setFontSize(timeStyle, 11);
                doc.insertString(doc.getLength(), "[" + time + "] ", timeStyle);

                Style userStyle = doc.addStyle("user_" + System.nanoTime(), null);
                StyleConstants.setForeground(userStyle, MSG_USER);
                StyleConstants.setBold(userStyle, true);
                StyleConstants.setFontFamily(userStyle, "Monospaced");
                StyleConstants.setFontSize(userStyle, 13);
                doc.insertString(doc.getLength(), msg.user + ": ", userStyle);

                Style textStyle = doc.addStyle("text_" + System.nanoTime(), null);
                StyleConstants.setForeground(textStyle, TEXT_PRIMARY);
                StyleConstants.setFontFamily(textStyle, "Monospaced");
                StyleConstants.setFontSize(textStyle, 13);
                doc.insertString(doc.getLength(), msg.text + "\n", textStyle);

            } catch (BadLocationException e) {
                e.printStackTrace();
            }

            pane.setCaretPosition(doc.getLength());

            int roomIdx = List.of(ROOMS).indexOf(room);
            if (roomIdx >= 0 && tabbedPane.getSelectedIndex() != roomIdx) {
                tabbedPane.setForegroundAt(roomIdx, YELLOW_WARN);
            }
        });
    }

    private void startConsumer(boolean fromBeginning) {
        if (consumer != null) {
            consumer.shutdown();
            try { consumerThread.join(3000); } catch (InterruptedException ignored) {}
        }

        consumer = new KafkaConsumerService(fromBeginning, null);
        consumer.addListener(this::appendMessage);

        consumerThread = new Thread(consumer, "kafka-consumer-thread");
        consumerThread.setDaemon(true);
        consumerThread.start();

        // Update broker status labels optimistically
        SwingUtilities.invokeLater(() -> {
            updateBrokerStatus(broker1Status, "kafka1:9092", true);
            updateBrokerStatus(broker2Status, "kafka2:9093", true);
        });
    }

    private void replayHistory() {
        int choice = JOptionPane.showConfirmDialog(this,
            "<html><b>Replay History</b><br><br>" +
            "Consumatorul va fi resetat la offset 0 și va reciti<br>" +
            "toate mesajele din istoricul Kafka (retention: 7 zile).<br><br>" +
            "Continui?</html>",
            "History Replay",
            JOptionPane.YES_NO_OPTION,
            JOptionPane.QUESTION_MESSAGE);

        if (choice != JOptionPane.YES_OPTION) return;

        clearAllRooms();
        appendSystemNote("⏮ HISTORY REPLAY – reading from offset 0...");
        startConsumer(true);
    }

    private void clearAllRooms() {
        SwingUtilities.invokeLater(() -> {
            for (JTextPane pane : roomPanes.values()) {
                pane.setText("");
            }
            eventLog.setText("");
            totalMessages = 0;
            msgCountLabel.setText("Messages received: 0");
        
            for (int i = 0; i < tabbedPane.getTabCount(); i++) {
                tabbedPane.setForegroundAt(i, TEXT_PRIMARY);
            }
        });
    }

    private void appendSystemNote(String note) {
        SwingUtilities.invokeLater(() -> {
            for (JTextPane pane : roomPanes.values()) {
                StyledDocument doc = pane.getStyledDocument();
                Style style = doc.addStyle("sys", null);
                StyleConstants.setForeground(style, YELLOW_WARN);
                StyleConstants.setItalic(style, true);
                try {
                    doc.insertString(doc.getLength(), ">>> " + note + "\n", style);
                } catch (BadLocationException ignored) {}
            }
        });
    }

    private void shutdown() {
        if (consumer != null) consumer.shutdown();
    }


    private String formatTime(String isoTimestamp) {
        try {
            return TIME_FMT.format(Instant.parse(isoTimestamp));
        } catch (Exception e) {
            return "??:??:??";
        }
    }

    private JLabel makeBrokerLabel(String broker) {
        JLabel label = new JLabel("● " + broker);
        label.setFont(new Font("Monospaced", Font.PLAIN, 11));
        label.setForeground(GREEN_OK);
        label.setBorder(new EmptyBorder(0, 8, 0, 0));
        return label;
    }

    private void updateBrokerStatus(JLabel label, String broker, boolean up) {
        label.setText((up ? "● " : "○ ") + broker);
        label.setForeground(up ? GREEN_OK : RED_ERR);
    }

    private JLabel makeSectionLabel(String text) {
        JLabel lbl = new JLabel(text.toUpperCase());
        lbl.setFont(new Font("Monospaced", Font.BOLD, 10));
        lbl.setForeground(TEXT_MUTED);
        lbl.setBorder(new EmptyBorder(8, 0, 2, 0));
        lbl.setAlignmentX(Component.LEFT_ALIGNMENT);
        return lbl;
    }

    private JButton makeButton(String text, Color bg) {
        JButton btn = new JButton(text);
        btn.setFont(new Font("Monospaced", Font.BOLD, 12));
        btn.setBackground(bg);
        btn.setForeground(Color.WHITE);
        btn.setBorder(new CompoundBorder(
            new LineBorder(bg.darker(), 1),
            new EmptyBorder(6, 14, 6, 14)
        ));
        btn.setFocusPainted(false);
        btn.setCursor(Cursor.getPredefinedCursor(Cursor.HAND_CURSOR));
        btn.addMouseListener(new MouseAdapter() {
            @Override public void mouseEntered(MouseEvent e) {
                btn.setBackground(bg.brighter());
            }
            @Override public void mouseExited(MouseEvent e) {
                btn.setBackground(bg);
            }
        });
        return btn;
    }

    public static void main(String[] args) {
        try {
            UIManager.setLookAndFeel(UIManager.getCrossPlatformLookAndFeelClassName());
        } catch (Exception ignored) {}

        UIManager.put("TabbedPane.selected",    BG_DARK);
        UIManager.put("TabbedPane.background",  BG_PANEL);
        UIManager.put("TabbedPane.foreground",  TEXT_PRIMARY);

        SwingUtilities.invokeLater(ChatGUI::new);
    }
}
