Attribute VB_Name = "Module1"
Option Explicit

' Complexity-guard fixture: a standard module, a class module and a form that
' call each other, replicated into independent module directories.

Public Function Twice(ByVal x As Long) As Long
    Twice = x * 2
End Function

Public Sub Run()
    Dim w As Widget
    Dim r As Long
    Set w = New Widget
    w.Go
    r = Twice(21)
    Call Report(r)
End Sub

Private Sub Report(ByVal value As Long)
    Dim text As String
    text = CStr(Twice(value))
End Sub
